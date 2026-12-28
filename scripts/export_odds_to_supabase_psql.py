#!/usr/bin/env python3
"""
Export odds from SQLite to Supabase via psql COPY + upsert.

- Builds a CSV for odds_outcomes within the fixture window.
- Loads into a staging table via COPY.
- Upserts into public.odds_outcomes with a change-only WHERE clause.
- Writes a JSON report for workflow artifacts.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sqlite3
import subprocess
import shutil
import urllib.parse
import tempfile
import time
import re
from contextlib import nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

DB_PATH = os.environ.get("JXD_DB_PATH", "data/jxd.sqlite")
DB_URL = os.environ.get("SUPABASE_DB_URL") or os.environ.get("SUPABASE_DB_URL_SESSION")
ODDS_MIN_PRICE = float(os.environ.get("ODDS_MIN_PRICE", "1.0"))
ODDS_MAX_PRICE = float(os.environ.get("ODDS_MAX_PRICE", "500"))

DEFAULT_MARKET_ALLOWLIST = {
    "moneyline",
    "double_chance",
    "draw_no_bet",
    "goals_over_under",
    "goals_over_under_first_half",
    "btts",
    "match_shots",
    "match_shots_on_target",
    "team_shots",
    "team_shots_on_target",
    "team_total_goals",
    "player_shots",
    "player_shots_on_target",
    "player_fouls_committed",
    "player_fouls_drawn",
    "player_to_score",
    "player_to_assist",
    "player_to_score_or_assist",
    "player_card",
    "player_tackles",
    "player_goalkeeper_saves",
}
DEFAULT_BOOKMAKER_CONFIG_PATH = Path(
    os.environ.get("ODDS_API_BOOKMAKER_CONFIG_PATH")
    or Path(__file__).resolve().parent.parent / "config" / "odds_api_bookmakers.json"
)
LINE_MARKET_KEYS = {
    "goals_over_under",
    "goals_over_under_first_half",
    "match_shots",
    "match_shots_on_target",
    "team_shots",
    "team_shots_on_target",
    "team_total_goals",
}
SETTLED_FIXTURE_STATUSES = (
    "SETTLED",
    "FINISHED",
    "FINAL",
    "ENDED",
    "COMPLETED",
    "FT",
    "AET",
    "PEN",
    "FT_PEN",
)
SETTLED_FIXTURE_STATUSES_SQL = ", ".join(
    f"'{status}'" for status in SETTLED_FIXTURE_STATUSES
)


def normalize_market_key(value: str) -> str:
    if not value:
        return ""
    return re.sub(r"[^a-z0-9_]+", "_", value.strip().lower()).strip("_")


def load_market_allowlist() -> Optional[set]:
    raw = (os.environ.get("ODDS_MARKET_ALLOWLIST") or "").strip()
    if raw:
        if raw.lower() in {"all", "*"}:
            return None
        items = {normalize_market_key(item) for item in raw.split(",") if item.strip()}
        return {item for item in items if item}
    return set(DEFAULT_MARKET_ALLOWLIST)


def load_publication_bookmaker_ids() -> List[int]:
    """Resolve the exact bookmaker snapshot owned by this publication."""
    try:
        payload = json.loads(DEFAULT_BOOKMAKER_CONFIG_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Unable to load bookmaker publication config: {DEFAULT_BOOKMAKER_CONFIG_PATH}"
        ) from exc
    items = payload.get("bookmakers") if isinstance(payload, dict) else None
    if (
        not isinstance(payload, dict)
        or payload.get("schemaVersion") != 1
        or not isinstance(items, list)
    ):
        raise RuntimeError(f"Invalid bookmaker publication config: {DEFAULT_BOOKMAKER_CONFIG_PATH}")
    configured = {
        str(item.get("name", "")).strip().casefold(): int(item["id"])
        for item in items
        if isinstance(item, dict) and item.get("name") and item.get("id") is not None
    }
    requested = [
        value.strip().casefold()
        for value in (os.environ.get("ODDS_BOOKMAKERS") or "").split(",")
        if value.strip()
    ]
    names = requested or list(configured)
    unknown = [name for name in names if name not in configured]
    if unknown:
        raise RuntimeError(
            "ODDS_BOOKMAKERS contains names outside the immutable publication config: "
            + ", ".join(unknown)
        )
    bookmaker_ids = sorted({configured[name] for name in names})
    if not bookmaker_ids:
        raise RuntimeError("Bookmaker publication scope is empty")
    return bookmaker_ids


def redact_db_url(db_url: str) -> str:
    if not db_url:
        return db_url
    if "://" in db_url:
        parsed = urllib.parse.urlparse(db_url)
        if parsed.password:
            netloc = f"{parsed.username}:***@{parsed.hostname}"
            if parsed.port:
                netloc += f":{parsed.port}"
            return parsed._replace(netloc=netloc).geturl()
        return db_url
    if "password=" in db_url:
        parts = []
        for part in db_url.split():
            if part.startswith("password="):
                parts.append("password=***")
            else:
                parts.append(part)
        return " ".join(parts)
    return db_url


def append_output(path: str, label: str, content: str) -> None:
    if not path:
        return
    with open(path, "a", encoding="utf-8") as f:
        f.write(f"--- {label} ---\n")
        f.write(content or "")
        if content and not content.endswith("\n"):
            f.write("\n")


def tail_text(path: str, max_lines: int = 200) -> str:
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        return ""
    lines = text.splitlines()
    if not lines:
        return ""
    return "\n".join(lines[-max_lines:])


def parse_league_ids(raw: str) -> List[int]:
    return [int(x) for x in raw.split(",") if x.strip()]


def market_clause_and_params(market_allowlist: Optional[Iterable[str]]) -> Tuple[str, List[str]]:
    if not market_allowlist:
        return "", []
    market_list = sorted(value for value in market_allowlist if value)
    placeholders = ",".join("?" for _ in market_list)
    return f"and o.market_key in ({placeholders})", market_list


def sqlite_window_bounds(
    days_back: int,
    days_forward: int,
    calendar_window: bool = False,
) -> Tuple[str, str]:
    now_utc = datetime.utcnow()
    if calendar_window:
        today_start = datetime.combine(now_utc.date(), datetime.min.time())
        start_dt = today_start - timedelta(days=max(0, days_back))
        end_dt = today_start + timedelta(days=max(0, days_forward) + 1)
        fmt = "%Y-%m-%d %H:%M:%S"
        return start_dt.strftime(fmt), end_dt.strftime(fmt)
    start_dt = now_utc - timedelta(days=max(0, days_back))
    end_dt = now_utc + timedelta(days=days_forward)
    fmt = "%Y-%m-%d %H:%M:%S"
    return start_dt.strftime(fmt), end_dt.strftime(fmt)


def postgres_window_predicate(
    days_back: int,
    days_forward: int,
    table_alias: str = "f",
    calendar_window: bool = False,
) -> str:
    prefix = f"{table_alias}." if table_alias else ""
    if calendar_window:
        today_start = "date_trunc('day', now() at time zone 'utc')"
        return (
            f"{prefix}starting_at >= {today_start} - interval '{days_back} days'\n"
            f"    and {prefix}starting_at < {today_start} + interval '{max(0, days_forward) + 1} days'"
        )
    return (
        f"{prefix}starting_at >= (now() at time zone 'utc') - interval '{days_back} days'\n"
        f"    and {prefix}starting_at < (now() at time zone 'utc') + interval '{days_forward} days'"
    )


def fetch_fixture_league_ids(
    conn: sqlite3.Connection,
    days_back: int,
    days_forward: int,
    calendar_window: bool = False,
) -> List[int]:
    start_dt, end_dt = sqlite_window_bounds(days_back, days_forward, calendar_window)
    cur = conn.cursor()
    cur.execute(
        """
        select distinct league_id
        from fixtures
        where league_id is not null
          and datetime(starting_at) >= ? and datetime(starting_at) < ?
        """,
        (start_dt, end_dt),
    )
    return [row[0] for row in cur.fetchall()]


def sql_array(values: List[int]) -> str:
    if not values:
        return "array[]::int[]"
    items = ",".join(str(v) for v in values)
    return f"array[{items}]::int[]"


def sql_text_array(values: Iterable[str]) -> str:
    items = [value for value in values if value]
    if not items:
        return "array[]::text[]"
    quoted = ",".join("'" + value.replace("'", "''") + "'" for value in items)
    return f"array[{quoted}]::text[]"


def run_psql_via_psycopg(
    db_url: str,
    sql: str,
    from_file: bool = False,
    label: str = "psql",
    err_path: Optional[str] = None,
    out_path: Optional[str] = None,
) -> str:
    import psycopg2

    sql_text = Path(sql).read_text(encoding="utf-8") if from_file else sql
    conn = None
    try:
        conn = psycopg2.connect(db_url)
        cur = conn.cursor()
        cur.execute(sql_text)
        output_lines: List[str] = []
        if cur.description:
            rows = cur.fetchall()
            for row in rows:
                output_lines.append("\t".join("" if v is None else str(v) for v in row))
        conn.commit()
        output = "\n".join(output_lines).strip()
        append_output(out_path, f"{label} stdout", output)
        return output
    except Exception as exc:
        message = f"psycopg2 failed ({label}): {exc}"
        append_output(err_path, f"{label} stderr", message)
        raise
    finally:
        if conn is not None:
            conn.close()


def run_psql(
    db_url: str,
    sql: str,
    from_file: bool = False,
    label: str = "psql",
    err_path: Optional[str] = None,
    out_path: Optional[str] = None,
) -> str:
    if not shutil.which("psql"):
        return run_psql_via_psycopg(
            db_url,
            sql,
            from_file=from_file,
            label=label,
            err_path=err_path,
            out_path=out_path,
        )
    cmd = [
        "psql",
        db_url,
        "-v",
        "ON_ERROR_STOP=1",
        "--echo-errors",
        "-v",
        "VERBOSITY=verbose",
        "-v",
        "SHOW_CONTEXT=always",
        "-At",
        "-F",
        "\t",
    ]
    if from_file:
        cmd.extend(["-f", sql])
    else:
        cmd.extend(["-c", sql])
    env = dict(os.environ)
    env.setdefault("PGCONNECT_TIMEOUT", "15")
    retry_limit = int(os.environ.get("PSQL_RETRIES", "3"))
    retry_sleep = float(os.environ.get("PSQL_RETRY_SLEEP", "2.0"))
    attempt = 0
    while True:
        attempt += 1
        try:
            proc = subprocess.run(cmd, check=True, capture_output=True, text=True, env=env)
            append_output(out_path, f"{label} stdout", proc.stdout or "")
            append_output(err_path, f"{label} stderr", proc.stderr or "")
            return (proc.stdout or "").strip()
        except subprocess.CalledProcessError as exc:
            safe_cmd = [redact_db_url(c) if c == db_url else c for c in cmd]
            header = (
                f"psql failed ({label}) exit={exc.returncode}\n"
                f"psql cmd: {' '.join(safe_cmd)}\n"
                f"attempt: {attempt}/{retry_limit}\n"
            )
            stderr = (exc.stderr or "").lower()
            stdout = (exc.stdout or "").lower()
            retryable = any(
                token in stderr or token in stdout
                for token in (
                    "connection to server",
                    "timeout expired",
                    "server closed the connection",
                    "lock timeout",
                    "canceling statement due to lock timeout",
                    "could not connect",
                    "ssl sycall error",
                    "terminating connection",
                    "too many connections",
                    "connection not open",
                )
            )
            print(header)
            print("psql stdout:\n", exc.stdout or "")
            print("psql stderr:\n", exc.stderr or "")
            append_output(out_path, f"{label} stdout", (exc.stdout or ""))
            append_output(err_path, f"{label} stderr", (exc.stderr or ""))
            append_output(err_path, f"{label} header", header)
            if retryable and attempt < retry_limit:
                sleep_seconds = retry_sleep * attempt
                print(f"Retrying psql in {sleep_seconds:.1f}s...", flush=True)
                time.sleep(sleep_seconds)
                continue
            raise


def build_outcomes_csv(
    conn: sqlite3.Connection,
    league_ids: Iterable[int],
    market_allowlist: Optional[Iterable[str]],
    days_back: int,
    days_forward: int,
    out_path: Path,
    progress_every: int,
    progress_fixtures: int,
    total_rows_estimate: int,
    total_fixtures_estimate: int,
    max_runtime_seconds: int,
    line_market_keys: Iterable[str],
    calendar_window: bool = False,
) -> Tuple[int, bool, Optional[int]]:
    start_dt, end_dt = sqlite_window_bounds(days_back, days_forward, calendar_window)
    params: List[object] = [start_dt, end_dt]
    league_clause = ""
    if league_ids:
        placeholders = ",".join("?" for _ in league_ids)
        league_clause = f"and f.league_id in ({placeholders})"
        params.extend(league_ids)
    market_clause, market_params = market_clause_and_params(market_allowlist)
    params.extend(market_params)
    line_keys = [key for key in line_market_keys if key]
    line_clause = ""
    if line_keys:
        line_placeholders = ",".join("?" for _ in line_keys)
        line_clause = (
            f"and (o.market_key not in ({line_placeholders}) "
            "or o.line is not null)"
        )
        params.extend(line_keys)

    cur = conn.cursor()
    cur.execute(
        f"""
        select o.fixture_id,
               o.bookmaker_id,
               o.market_key,
               o.selection_key,
               o.line,
               o.price_decimal,
               o.price_american,
               o.participant_type,
               o.participant_id,
               o.last_updated_at
        from odds_outcomes o
        join fixtures f on f.id = o.fixture_id
        where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
          {league_clause}
          {market_clause}
          {line_clause}
        order by o.fixture_id
        """,
        params,
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "fixture_id",
                "bookmaker_id",
                "market_key",
                "selection_key",
                "line",
                "price_decimal",
                "price_american",
                "participant_type",
                "participant_id",
                "last_updated_at",
            ]
        )

        total_rows = 0
        total_fixtures = 0
        last_report_rows = 0
        last_report_fixtures = 0
        last_fixture_id: Optional[int] = None
        partial_run = False
        start = time.time()
        while True:
            rows = cur.fetchmany(2000)
            if not rows:
                break
            for row in rows:
                fixture_id = row[0]
                if fixture_id != last_fixture_id:
                    total_fixtures += 1
                    last_fixture_id = fixture_id
                writer.writerow(row)
                total_rows += 1
            elapsed = time.time() - start
            should_log_rows = progress_every and (total_rows - last_report_rows) >= progress_every
            should_log_fixtures = progress_fixtures and (total_fixtures - last_report_fixtures) >= progress_fixtures
            if should_log_rows or should_log_fixtures:
                rows_per_sec = total_rows / elapsed if elapsed > 0 else 0.0
                fixtures_per_sec = total_fixtures / elapsed if elapsed > 0 else 0.0
                eta_seconds = None
                if total_rows_estimate > 0 and rows_per_sec > 0:
                    eta_seconds = max(0.0, (total_rows_estimate - total_rows) / rows_per_sec)
                elif total_fixtures_estimate > 0 and fixtures_per_sec > 0:
                    eta_seconds = max(0.0, (total_fixtures_estimate - total_fixtures) / fixtures_per_sec)
                eta_text = f"{eta_seconds:.0f}" if eta_seconds is not None else "n/a"
                print(
                    "CSV progress "
                    f"rows={total_rows} fixtures={total_fixtures} "
                    f"rows_per_sec={rows_per_sec:.1f} fixtures_per_sec={fixtures_per_sec:.2f} "
                    f"elapsed_sec={elapsed:.0f} eta_sec={eta_text} "
                    f"last_fixture_id={last_fixture_id}",
                    flush=True,
                )
                if should_log_rows:
                    last_report_rows = total_rows
                if should_log_fixtures:
                    last_report_fixtures = total_fixtures
            if max_runtime_seconds and elapsed > max_runtime_seconds:
                partial_run = True
                break
            if partial_run:
                break

    return total_rows, partial_run, last_fixture_id


def write_csv_head(csv_path: Path, out_path: Path, max_lines: int = 200) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("r", encoding="utf-8") as src, out_path.open("w", encoding="utf-8") as dst:
        for idx, line in enumerate(src, start=1):
            dst.write(line)
            if idx >= max_lines:
                break


def write_csv_summary(csv_path: Path, out_path: Path, top_n: int = 50) -> None:
    counts: Dict[str, int] = {}
    mapped: Dict[str, int] = {}
    bookmaker_counts: Dict[str, int] = {}
    unmatched_keys: Dict[str, int] = {}
    unmatched_team_keys: Dict[str, int] = {}
    line_missing_keys: Dict[str, int] = {}
    team_unmapped_keys: Dict[str, int] = {}
    total_rows = 0
    line_markets = {
        "team_shots",
        "team_shots_on_target",
        "match_shots",
        "match_shots_on_target",
    }
    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            total_rows += 1
            ptype = (row.get("participant_type") or "").strip() or "null"
            counts[ptype] = counts.get(ptype, 0) + 1
            pid = (row.get("participant_id") or "").strip()
            if pid:
                mapped[ptype] = mapped.get(ptype, 0) + 1
            bookmaker_id = (row.get("bookmaker_id") or "").strip() or "null"
            bookmaker_counts[bookmaker_id] = bookmaker_counts.get(bookmaker_id, 0) + 1
            if ptype == "player" and not pid:
                selection_key = (row.get("selection_key") or "").strip()
                if selection_key:
                    unmatched_keys[selection_key] = unmatched_keys.get(selection_key, 0) + 1
            if ptype == "team" and not pid:
                selection_key = (row.get("selection_key") or "").strip()
                if selection_key:
                    unmatched_team_keys[selection_key] = unmatched_team_keys.get(selection_key, 0) + 1
            market_key = (row.get("market_key") or "").strip()
            if market_key in line_markets:
                selection_key = (row.get("selection_key") or "").strip()
                line_val = (row.get("line") or "").strip()
                if not line_val:
                    line_missing_keys[selection_key] = line_missing_keys.get(selection_key, 0) + 1
                if market_key.startswith("team_") and not pid:
                    team_unmapped_keys[selection_key] = team_unmapped_keys.get(selection_key, 0) + 1
    top_unmatched = sorted(unmatched_keys.items(), key=lambda item: item[1], reverse=True)[:top_n]
    top_team_unmatched = sorted(unmatched_team_keys.items(), key=lambda item: item[1], reverse=True)[:30]
    top_line_missing = sorted(line_missing_keys.items(), key=lambda item: item[1], reverse=True)[:50]
    top_team_unmapped = sorted(team_unmapped_keys.items(), key=lambda item: item[1], reverse=True)[:50]
    payload = {
        "total_rows": total_rows,
        "counts_by_participant_type": counts,
        "mapped_by_participant_type": mapped,
        "rows_by_bookmaker_id": bookmaker_counts,
        "unmatched_player_selection_keys": [
            {"selection_key": key, "count": count} for key, count in top_unmatched
        ],
        "unmatched_team_selection_keys": [
            {"selection_key": key, "count": count} for key, count in top_team_unmatched
        ],
        "line_missing_selection_keys": [
            {"selection_key": key, "count": count} for key, count in top_line_missing
        ],
        "team_unmapped_selection_keys": [
            {"selection_key": key, "count": count} for key, count in top_team_unmapped
        ],
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def count_invalid_goals_over_under(
    conn: sqlite3.Connection,
    league_ids: Iterable[int],
    days_back: int,
    days_forward: int,
    calendar_window: bool = False,
) -> int:
    start_dt, end_dt = sqlite_window_bounds(days_back, days_forward, calendar_window)
    params: List[object] = [start_dt, end_dt]
    league_clause = ""
    if league_ids:
        placeholders = ",".join("?" for _ in league_ids)
        league_clause = f"and f.league_id in ({placeholders})"
        params.extend(league_ids)
    cur = conn.cursor()
    cur.execute(
        f"""
        select count(*)
        from odds_outcomes o
        join fixtures f on f.id = o.fixture_id
        where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
          {league_clause}
          and o.market_key in ('goals_over_under','goals_over_under_first_half')
          and (o.selection_key not in ('over','under') or o.line is null)
        """,
        params,
    )
    row = cur.fetchone()
    return int(row[0] or 0)


def fetch_sqlite_bookmaker_counts(
    conn: sqlite3.Connection,
    league_ids: Iterable[int],
    days_back: int,
    days_forward: int,
    market_allowlist: Optional[Iterable[str]],
    calendar_window: bool = False,
) -> Dict[str, int]:
    start_dt, end_dt = sqlite_window_bounds(days_back, days_forward, calendar_window)
    params: List[object] = [start_dt, end_dt]
    league_clause = ""
    if league_ids:
        placeholders = ",".join("?" for _ in league_ids)
        league_clause = f"and f.league_id in ({placeholders})"
        params.extend(league_ids)
    market_clause, market_params = market_clause_and_params(market_allowlist)
    params.extend(market_params)
    cur = conn.cursor()
    cur.execute(
        f"""
        select o.bookmaker_id, count(*)
        from odds_outcomes o
        join fixtures f on f.id = o.fixture_id
        where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
          {league_clause}
          {market_clause}
        group by o.bookmaker_id
        order by o.bookmaker_id
        """,
        params,
    )
    return {str(row[0]): int(row[1]) for row in cur.fetchall()}


def prematch_holds(conn: sqlite3.Connection) -> list[dict]:
    """Only explicit, current P1/P2 removals can widen the ordinary delivery delete scope."""
    if not conn.execute("select 1 from sqlite_master where type='table' and name='odds_prematch_holds'").fetchone():
        return []
    rows = conn.execute("""
        select f.id, f.league_id, f.starting_at
        from odds_prematch_holds h join fixtures f on f.id=h.fixture_id
        where datetime(f.starting_at) between datetime('now','-2 hours') and datetime('now','+24 hours')
          and not exists (select 1 from odds_outcomes o where o.fixture_id=h.fixture_id)
    """)
    return [{"fixture_id": int(fid), "league_id": int(league), "source_starting_at": start,
             "near_hold": True} for fid, league, start in rows]


def stage_and_upsert(
    db_url: str,
    csv_path: Path,
    league_label: str,
    league_ids: List[int],
    days_back: int,
    days_forward: int,
    market_allowlist: Optional[Iterable[str]],
    keep_sql: bool,
    err_path: Optional[str],
    out_path: Optional[str],
    calendar_window: bool = False,
    atomic_context=None,
    complete_snapshot: bool = False,
    publication_bookmaker_ids: Optional[Iterable[int]] = None,
    held_fixture_ids: Optional[Iterable[int]] = None,
) -> Dict[str, int]:
    cols = [
        "fixture_id",
        "bookmaker_id",
        "market_key",
        "selection_key",
        "line",
        "price_decimal",
        "price_american",
        "participant_type",
        "participant_id",
        "last_updated_at",
    ]
    cols_sql = ", ".join(cols)
    csv_path_sql = csv_path.as_posix().replace("'", "''")
    copy_line = (
        f"\\copy odds_outcomes_stage ({cols_sql}) "
        f"from '{csv_path_sql}' with (format csv, header true);"
    )
    lock_timeout = os.environ.get("ODDS_LOCK_TIMEOUT", "0")
    statement_timeout = os.environ.get("ODDS_STATEMENT_TIMEOUT", "0")
    advisory_lock_key = os.environ.get("ODDS_ADVISORY_LOCK_KEY", "982374")
    idle_tx_timeout = os.environ.get("ODDS_IDLE_TX_TIMEOUT", "0")
    use_advisory_lock = os.environ.get("ODDS_USE_ADVISORY_LOCK", "").lower() in {"1", "true", "yes"}
    league_filter = ""
    if league_ids:
        league_filter = f"and f.league_id = any({sql_array(league_ids)})"
    allowlist_items = [value for value in (market_allowlist or []) if value]
    allowlist_array = sql_text_array(sorted(allowlist_items)) if allowlist_items else ""
    fixture_window_sql = (
        f"with fixture_window as (\n"
        f"  select f.id, f.home_team_id, f.away_team_id,\n"
        f"         (\n"
        f"           upper(regexp_replace(coalesce(f.status, ''), '[^A-Z0-9]+', '_', 'g')) in ({SETTLED_FIXTURE_STATUSES_SQL})\n"
        f"           or upper(regexp_replace(coalesce(f.status_code, ''), '[^A-Z0-9]+', '_', 'g')) in ({SETTLED_FIXTURE_STATUSES_SQL})\n"
        f"           or (f.home_score is not null and f.away_score is not null and f.starting_at < (now() at time zone 'utc'))\n"
        f"         ) as is_settled\n"
        f"  from public.fixtures f\n"
        f"  where {postgres_window_predicate(days_back, days_forward, 'f', calendar_window)}\n"
        f"    {league_filter}\n"
        f")"
    )
    bookmaker_ids = sorted({int(value) for value in (publication_bookmaker_ids or [])})
    if complete_snapshot and (not allowlist_items or not bookmaker_ids):
        raise ValueError(
            "Complete snapshot reconciliation requires market and bookmaker allowlists"
        )
    if complete_snapshot:
        publication_scope_sql = f"""
{fixture_window_sql}, bookmaker_scope as (
  select unnest({sql_array(bookmaker_ids)})::integer as bookmaker_id
), market_scope as (
  select unnest({allowlist_array})::text as market_key
)
select fw.id as fixture_id, b.bookmaker_id, m.market_key
from fixture_window fw
cross join bookmaker_scope b
cross join market_scope m
where not fw.is_settled
"""
    else:
        publication_scope_sql = """
select distinct fixture_id, bookmaker_id, market_key
from odds_outcomes_stage
"""
    # A held match has no CSV rows. Include its existing markets in the same
    # transaction, preserving settled history and unrelated empty snapshots.
    held_ids = sorted({int(fid) for fid in (held_fixture_ids or [])})
    if held_ids and not complete_snapshot:
        publication_scope_sql += f"""
union
select o.fixture_id, o.bookmaker_id, o.market_key
from public.odds_outcomes o join public.fixtures f on f.id=o.fixture_id
where o.fixture_id = any({sql_array(held_ids)})
  and (f.starting_at > (now() at time zone 'utc')
       or (f.starting_at >= (now() at time zone 'utc') - interval '2 hours'
           and f.status in ('NS','SCHEDULED','TBA') and f.status_code in ('NS','SCHEDULED','TBA')))
  and f.home_score is null and f.away_score is null
  and f.home_ht_score is null and f.away_ht_score is null
  and upper(coalesce(f.status,'')) not in ({SETTLED_FIXTURE_STATUSES_SQL})
  and upper(coalesce(f.status_code,'')) not in ({SETTLED_FIXTURE_STATUSES_SQL})
"""
    create_source_tables_sql = f"""
create temp table odds_outcomes_scopes on commit drop as
{publication_scope_sql};
create unique index on odds_outcomes_scopes (fixture_id, bookmaker_id, market_key);

create temp table odds_outcomes_src on commit drop as
{fixture_window_sql}
  -- The database uniqueness rule treats NULL lines as the -9999 sentinel.
  -- Normalize the same way here or a feed containing both NULL and -9999
  -- produces two source rows that collide during the insert.
  select distinct on (
    fixture_id, bookmaker_id, market_key, selection_key,
    coalesce(line, -9999)
  )
    fixture_id, bookmaker_id, market_key, selection_key, line,
    price_decimal, price_american, participant_type, participant_id, last_updated_at
  from odds_outcomes_stage s
  join fixture_window fw on fw.id = s.fixture_id
  where price_decimal is null or (price_decimal > {ODDS_MIN_PRICE} and price_decimal <= {ODDS_MAX_PRICE})
  order by fixture_id, bookmaker_id, market_key, selection_key,
           coalesce(line, -9999),
           last_updated_at desc nulls last;
create unique index on odds_outcomes_src (
  fixture_id, bookmaker_id, market_key, selection_key, (coalesce(line, -9999))
);
analyze odds_outcomes_scopes;
analyze odds_outcomes_src;
"""
    src_cte = f"""
{fixture_window_sql}, src as (
  select * from odds_outcomes_src
)
"""
    change_counts_sql = f"""{src_cte}, classified as (
  select
    case
      when o.id is null then 'inserted'
      when fw.is_settled then 'unchanged'
      when o.price_decimal is distinct from s.price_decimal
        or o.price_american is distinct from s.price_american then 'price_changed'
      when o.participant_type is distinct from s.participant_type
        or o.participant_id is distinct from s.participant_id then 'participant_changed'
      when o.last_updated_at is distinct from s.last_updated_at then 'timestamp_only'
      else 'unchanged'
    end as change_kind,
    (
      o.id is not null
      and not fw.is_settled
      and (
        o.price_decimal is distinct from s.price_decimal
        or o.price_american is distinct from s.price_american
        or o.participant_type is distinct from s.participant_type
        or o.participant_id is distinct from s.participant_id
        or o.last_updated_at is distinct from s.last_updated_at
      )
    ) as will_update,
    (
      o.id is not null
      and not fw.is_settled
      and (
        o.participant_type is distinct from s.participant_type
        or o.participant_id is distinct from s.participant_id
      )
    ) as participant_changed
  from src s
  join fixture_window fw on fw.id = s.fixture_id
  left join public.odds_outcomes o
    on o.fixture_id = s.fixture_id
   and o.bookmaker_id = s.bookmaker_id
   and o.market_key = s.market_key
   and o.selection_key = s.selection_key
   and coalesce(o.line, -9999) = coalesce(s.line, -9999)
)
select
  count(*) filter (where change_kind = 'inserted')::bigint as inserted,
  count(*) filter (where will_update)::bigint as updated,
  count(*) filter (where change_kind = 'price_changed')::bigint as price_changed,
  count(*) filter (where participant_changed)::bigint as participant_changed,
  count(*) filter (where change_kind = 'timestamp_only')::bigint as timestamp_only,
  count(*) filter (where change_kind = 'unchanged')::bigint as unchanged
from classified;
"""
    change_counts_sql = f"""{src_cte}, classified as (
  select
    case
      when o.id is null then 'inserted'
      when fw.is_settled then 'unchanged'
      when o.price_decimal is distinct from s.price_decimal
        or o.price_american is distinct from s.price_american then 'price_changed'
      when o.participant_type is distinct from s.participant_type
        or o.participant_id is distinct from s.participant_id then 'participant_changed'
      when o.last_updated_at is distinct from s.last_updated_at then 'timestamp_only'
      else 'unchanged'
    end as change_kind,
    (
      o.id is not null
      and not fw.is_settled
      and (
        o.price_decimal is distinct from s.price_decimal
        or o.price_american is distinct from s.price_american
        or o.participant_type is distinct from s.participant_type
        or o.participant_id is distinct from s.participant_id
        or o.last_updated_at is distinct from s.last_updated_at
      )
    ) as will_update,
    (
      o.id is not null
      and not fw.is_settled
      and (
        o.participant_type is distinct from s.participant_type
        or o.participant_id is distinct from s.participant_id
      )
    ) as participant_changed
  from src s
  join fixture_window fw on fw.id = s.fixture_id
  left join public.odds_outcomes o
    on o.fixture_id = s.fixture_id
   and o.bookmaker_id = s.bookmaker_id
   and o.market_key = s.market_key
   and o.selection_key = s.selection_key
   and coalesce(o.line, -9999) = coalesce(s.line, -9999)
)
select
  count(*) filter (where change_kind = 'inserted')::bigint as inserted,
  count(*) filter (where will_update)::bigint as updated,
  count(*) filter (where change_kind = 'price_changed')::bigint as price_changed,
  count(*) filter (where participant_changed)::bigint as participant_changed,
  count(*) filter (where change_kind = 'timestamp_only')::bigint as timestamp_only,
  count(*) filter (where change_kind = 'unchanged')::bigint as unchanged
from classified;
"""
    upsert_sql = f"""{src_cte}
insert into public.odds_outcomes as o (
  fixture_id, bookmaker_id, market_key, selection_key, line,
  price_decimal, price_american, participant_type, participant_id, last_updated_at
)
select
  fixture_id, bookmaker_id, market_key, selection_key, line,
  price_decimal, price_american, participant_type, participant_id, last_updated_at
from src
on conflict (
  fixture_id,
  bookmaker_id,
  market_key,
  selection_key,
  (coalesce(line, -9999))
) do update set
  price_decimal = excluded.price_decimal,
  price_american = excluded.price_american,
  participant_type = excluded.participant_type,
  participant_id = excluded.participant_id,
  last_updated_at = excluded.last_updated_at
where
  not exists (
    select 1 from fixture_window fw
    where fw.id = o.fixture_id and fw.is_settled
  )
  and (
    o.price_decimal is distinct from excluded.price_decimal
  or o.price_american is distinct from excluded.price_american
  or o.participant_type is distinct from excluded.participant_type
  or o.participant_id is distinct from excluded.participant_id
  or o.last_updated_at is distinct from excluded.last_updated_at
  );
"""
    src_count_sql = f"""{src_cte}
select 'src_count', count(*)::bigint from src;
"""
    match_delete_sql = f"""
{fixture_window_sql},
parsed_match as (
  select
    o.ctid as ctid,
    o.fixture_id,
    o.bookmaker_id,
    o.market_key,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)$', '\\3') as new_sel,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)$', '\\1.\\2')::numeric as new_line,
    o.price_decimal,
    o.price_american,
    o.last_updated_at
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('match_shots','match_shots_on_target')
    and o.line is null
    and o.selection_key ~ '^[0-9]+_[0-9]+_(over|under)$'
  union all
  select
    o.ctid as ctid,
    o.fixture_id,
    o.bookmaker_id,
    o.market_key,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)$', '\\1') as new_sel,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)$', '\\2.\\3')::numeric as new_line,
    o.price_decimal,
    o.price_american,
    o.last_updated_at
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('match_shots','match_shots_on_target')
    and o.line is null
    and o.selection_key ~ '^(over|under)_[0-9]+_[0-9]+$'
),
match_merge as (
  update public.odds_outcomes o
  set price_decimal = p.price_decimal,
      price_american = p.price_american,
      last_updated_at = p.last_updated_at
  from parsed_match p
  where o.fixture_id = p.fixture_id
    and o.bookmaker_id = p.bookmaker_id
    and o.market_key = p.market_key
    and o.selection_key = p.new_sel
    and o.line = p.new_line
    and (
      o.last_updated_at is null
      or (p.last_updated_at is not null and p.last_updated_at > o.last_updated_at)
    )
  returning 1
)
delete from public.odds_outcomes o
using parsed_match p
where o.ctid = p.ctid
  and exists (
    select 1
    from public.odds_outcomes o2
    where o2.fixture_id = p.fixture_id
      and o2.bookmaker_id = p.bookmaker_id
      and o2.market_key = p.market_key
      and o2.selection_key = p.new_sel
      and o2.line = p.new_line
  );
"""
    match_update_sql = f"""
{fixture_window_sql},
parsed_match as (
  select
    o.ctid as ctid,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)$', '\\3') as new_sel,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)$', '\\1.\\2')::numeric as new_line
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('match_shots','match_shots_on_target')
    and o.line is null
    and o.selection_key ~ '^[0-9]+_[0-9]+_(over|under)$'
  union all
  select
    o.ctid as ctid,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)$', '\\1') as new_sel,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)$', '\\2.\\3')::numeric as new_line
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('match_shots','match_shots_on_target')
    and o.line is null
    and o.selection_key ~ '^(over|under)_[0-9]+_[0-9]+$'
)
update public.odds_outcomes o
set line = p.new_line,
    selection_key = p.new_sel,
    participant_type = null,
    participant_id = null
from parsed_match p
where o.ctid = p.ctid;
"""
    team_delete_sql = f"""
{fixture_window_sql},
parsed_team as (
  select
    o.ctid as ctid,
    o.fixture_id,
    o.bookmaker_id,
    o.market_key,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)_(?:team_)?(1|2)$', '\\1') as new_sel,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)_(?:team_)?(1|2)$', '\\2.\\3')::numeric as new_line,
    case
      when regexp_replace(o.selection_key, '^.*_(?:team_)?(1|2)$', '\\1') = '1' then fw.home_team_id
      else fw.away_team_id
    end as new_participant_id,
    o.price_decimal,
    o.price_american,
    o.last_updated_at
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('team_shots','team_shots_on_target')
    and o.selection_key ~ '^(over|under)_[0-9]+_[0-9]+_(?:team_)?[12]$'
  union all
  select
    o.ctid as ctid,
    o.fixture_id,
    o.bookmaker_id,
    o.market_key,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)_(?:team_)?(1|2)$', '\\3') as new_sel,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)_(?:team_)?(1|2)$', '\\1.\\2')::numeric as new_line,
    case
      when regexp_replace(o.selection_key, '^.*_(?:team_)?(1|2)$', '\\1') = '1' then fw.home_team_id
      else fw.away_team_id
    end as new_participant_id,
    o.price_decimal,
    o.price_american,
    o.last_updated_at
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('team_shots','team_shots_on_target')
    and o.selection_key ~ '^[0-9]+_[0-9]+_(over|under)_(?:team_)?[12]$'
),
team_merge as (
  update public.odds_outcomes o
  set price_decimal = p.price_decimal,
      price_american = p.price_american,
      last_updated_at = p.last_updated_at
  from parsed_team p
  where o.fixture_id = p.fixture_id
    and o.bookmaker_id = p.bookmaker_id
    and o.market_key = p.market_key
    and o.selection_key = p.new_sel
    and o.line = p.new_line
    and (
      o.last_updated_at is null
      or (p.last_updated_at is not null and p.last_updated_at > o.last_updated_at)
    )
  returning 1
)
delete from public.odds_outcomes o
using parsed_team p
where o.ctid = p.ctid
  and exists (
    select 1
    from public.odds_outcomes o2
    where o2.fixture_id = p.fixture_id
      and o2.bookmaker_id = p.bookmaker_id
      and o2.market_key = p.market_key
      and o2.selection_key = p.new_sel
      and o2.line = p.new_line
  );
"""
    team_update_sql = f"""
{fixture_window_sql},
parsed_team as (
  select
    o.ctid as ctid,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)_(?:team_)?(1|2)$', '\\1') as new_sel,
    regexp_replace(o.selection_key, '^(over|under)_([0-9]+)_([0-9]+)_(?:team_)?(1|2)$', '\\2.\\3')::numeric as new_line,
    case
      when regexp_replace(o.selection_key, '^.*_(?:team_)?(1|2)$', '\\1') = '1' then fw.home_team_id
      else fw.away_team_id
    end as new_participant_id
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('team_shots','team_shots_on_target')
    and o.selection_key ~ '^(over|under)_[0-9]+_[0-9]+_(?:team_)?[12]$'
  union all
  select
    o.ctid as ctid,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)_(?:team_)?(1|2)$', '\\3') as new_sel,
    regexp_replace(o.selection_key, '^([0-9]+)_([0-9]+)_(over|under)_(?:team_)?(1|2)$', '\\1.\\2')::numeric as new_line,
    case
      when regexp_replace(o.selection_key, '^.*_(?:team_)?(1|2)$', '\\1') = '1' then fw.home_team_id
      else fw.away_team_id
    end as new_participant_id
  from public.odds_outcomes o
  join fixture_window fw on fw.id = o.fixture_id
  where not fw.is_settled
    and o.market_key in ('team_shots','team_shots_on_target')
    and o.selection_key ~ '^[0-9]+_[0-9]+_(over|under)_(?:team_)?[12]$'
)
update public.odds_outcomes o
set line = p.new_line,
    selection_key = p.new_sel,
    participant_type = 'team',
    participant_id = p.new_participant_id
from parsed_team p
where o.ctid = p.ctid
  and p.new_participant_id is not null;
"""
    cleanup_match_sql = f"""
{fixture_window_sql}
delete from public.odds_outcomes o
using fixture_window fw
where o.fixture_id = fw.id
  and not fw.is_settled
  and o.market_key in ('match_shots','match_shots_on_target')
  and o.line is null
  and o.selection_key in ('over','under');
"""
    cleanup_goals_sql = f"""
{fixture_window_sql}
delete from public.odds_outcomes o
using fixture_window fw
where o.fixture_id = fw.id
  and not fw.is_settled
  and o.market_key in ('goals_over_under','goals_over_under_first_half')
  and (o.selection_key not in ('over','under') or o.line is null);
"""
    cleanup_team_sql = f"""
{fixture_window_sql}
delete from public.odds_outcomes o
using fixture_window fw
where o.fixture_id = fw.id
  and not fw.is_settled
  and o.market_key in ('team_shots','team_shots_on_target')
  and o.line in (1,2)
  and o.selection_key in ('over','under');
"""
    delete_missing_markets = os.environ.get("ODDS_DELETE_MISSING_MARKETS", "").lower() in {
        "1",
        "true",
        "yes",
    }
    missing_markets_sql = ""
    if allowlist_items and delete_missing_markets:
        missing_markets_sql = f"""
{fixture_window_sql}, stage_markets as (
  select distinct fixture_id, bookmaker_id, market_key
  from odds_outcomes_stage
),
fixture_bookmakers as (
  select distinct fixture_id, bookmaker_id
  from odds_outcomes_stage
),
allowlist as (
  select unnest({allowlist_array})::text as market_key
),
missing as (
  select fb.fixture_id, fb.bookmaker_id, al.market_key
  from fixture_bookmakers fb
  join fixture_window fw on fw.id = fb.fixture_id
  cross join allowlist al
  left join stage_markets sm
    on sm.fixture_id = fb.fixture_id
   and sm.bookmaker_id = fb.bookmaker_id
   and sm.market_key = al.market_key
  where sm.market_key is null
    and not fw.is_settled
),
deleted as (
  delete from public.odds_outcomes o
  using missing m
  where o.fixture_id = m.fixture_id
    and o.bookmaker_id = m.bookmaker_id
    and o.market_key = m.market_key
  returning 1
)
select 'deleted_missing_markets', count(*)::bigint from deleted;
"""
    deleted_existing_sql = f"""
{fixture_window_sql}, deleted as (
  delete from public.odds_outcomes o
  using odds_outcomes_scopes s
  join fixture_window fw on fw.id = s.fixture_id
  where o.fixture_id = s.fixture_id
    and o.bookmaker_id = s.bookmaker_id
    and o.market_key = s.market_key
    and not fw.is_settled
    and not exists (
      select 1
      from odds_outcomes_src src
      where src.fixture_id = o.fixture_id
        and src.bookmaker_id = o.bookmaker_id
        and src.market_key = o.market_key
        and src.selection_key = o.selection_key
        and coalesce(src.line, -9999) = coalesce(o.line, -9999)
    )
  returning 1
)
select 'deleted_existing', count(*)::bigint from deleted;
"""
    sql_lines = [
        "\\set ON_ERROR_STOP on",
        f"set statement_timeout = '{statement_timeout}';",
        f"set lock_timeout = '{lock_timeout}';",
        f"set idle_in_transaction_session_timeout = '{idle_tx_timeout}';",
        "begin;",
    ]
    if use_advisory_lock:
        sql_lines.append(f"select pg_advisory_xact_lock({advisory_lock_key});")
    sql_lines += [
        "create temp table odds_outcomes_stage on commit drop as",
        f"  select {cols_sql} from public.odds_outcomes with no data;",
        copy_line,
        "",
        create_source_tables_sql,
        "",
        "select 'stage_count', count(*)::bigint from odds_outcomes_stage;",
        "",
        deleted_existing_sql,
        "",
        src_count_sql,
        "",
        change_counts_sql,
        "",
    ]
    if missing_markets_sql:
        sql_lines.append(missing_markets_sql)
        sql_lines.append("")
    sql_lines += [
        upsert_sql,
        match_delete_sql,
        match_update_sql,
        team_delete_sql,
        team_update_sql,
        cleanup_goals_sql,
        cleanup_match_sql,
        cleanup_team_sql,
        "commit;",
    ]

    def stage_and_upsert_psycopg() -> Dict[str, int]:
        import psycopg2

        counts = {
            "stage_count": 0,
            "deleted_existing": 0,
            "deleted_missing_markets": 0,
            "src_count": 0,
            "upserted_total": 0,
            "inserted": 0,
            "updated": 0,
            "price_changed": 0,
            "participant_changed": 0,
            "timestamp_only": 0,
            "unchanged": 0,
        }
        conn = atomic_context.connection if atomic_context is not None else psycopg2.connect(db_url)
        try:
            cur = conn.cursor()
            phase_step = atomic_context.phase_step if atomic_context is not None else lambda _: nullcontext()

            def run_sql(phase: str, statement: str) -> None:
                with phase_step(phase):
                    cur.execute(statement)

            if atomic_context is None:
                cur.execute(f"set statement_timeout = '{statement_timeout}';")
                cur.execute(f"set lock_timeout = '{lock_timeout}';")
                cur.execute(f"set idle_in_transaction_session_timeout = '{idle_tx_timeout}';")
                cur.execute("begin;")
                if use_advisory_lock:
                    cur.execute(f"select pg_advisory_xact_lock({advisory_lock_key});")
            else:
                with phase_step("capture_pre_usable"):
                    atomic_context.capture_pre_usable()
            run_sql("stage_create",
                "create temp table odds_outcomes_stage on commit drop as "
                f"select {cols_sql} from public.odds_outcomes with no data;"
            )
            copy_sql = (
                f"COPY odds_outcomes_stage ({cols_sql}) "
                "FROM STDIN WITH (FORMAT csv, HEADER true);"
            )
            with csv_path.open("r", encoding="utf-8") as f:
                with phase_step("stage_copy"):
                    cur.copy_expert(copy_sql, f)
            run_sql("source_tables_build", create_source_tables_sql)
            run_sql("stage_count", "select count(*)::bigint from odds_outcomes_stage;")
            row = cur.fetchone()
            if row:
                counts["stage_count"] = int(row[0])
            run_sql("delete_existing", deleted_existing_sql)
            row = cur.fetchone()
            if row:
                counts["deleted_existing"] = int(row[-1])
            if missing_markets_sql:
                run_sql("delete_missing_markets", missing_markets_sql)
                row = cur.fetchone()
                if row:
                    counts["deleted_missing_markets"] = int(row[-1])
            run_sql("change_classification", change_counts_sql)
            row = cur.fetchone()
            if row and len(row) >= 6:
                counts["inserted"] = int(row[0])
                counts["updated"] = int(row[1])
                counts["price_changed"] = int(row[2])
                counts["participant_changed"] = int(row[3])
                counts["timestamp_only"] = int(row[4])
                counts["unchanged"] = int(row[5])
            run_sql("source_count", src_count_sql)
            row = cur.fetchone()
            if row:
                counts["src_count"] = int(row[-1])
            run_sql("canonical_upsert", upsert_sql)
            counts["upserted_total"] = counts["inserted"] + counts["updated"]
            run_sql("match_alias_delete", match_delete_sql)
            run_sql("match_alias_update", match_update_sql)
            run_sql("team_alias_delete", team_delete_sql)
            run_sql("team_alias_update", team_update_sql)
            run_sql("goals_cleanup", cleanup_goals_sql)
            run_sql("match_cleanup", cleanup_match_sql)
            run_sql("team_cleanup", cleanup_team_sql)
            if atomic_context is not None:
                atomic_context.before_commit()
            run_sql("transaction_commit", "commit;")
            return counts
        finally:
            if atomic_context is None:
                conn.close()

    if atomic_context is not None:
        return stage_and_upsert_psycopg()
    if not shutil.which("psql"):
        counts = stage_and_upsert_psycopg()
        return counts

    sql = "\n".join(sql_lines)
    sql_path: Optional[str] = None
    if keep_sql or os.environ.get("KEEP_SQL") == "1":
        sql_path = f"/tmp/odds_psql_sql_{league_label}.sql"
        Path(sql_path).write_text(sql, encoding="utf-8")
        print(f"psql sql path: {sql_path}", flush=True)
    else:
        with tempfile.NamedTemporaryFile("w", delete=False, suffix=".sql") as f:
            f.write(sql)
            sql_path = f.name

    guard_pattern = re.compile(r"::bigint\\s+filter", re.IGNORECASE)
    sql_text = Path(sql_path).read_text(encoding="utf-8")
    guard_match = guard_pattern.search(sql_text)
    if guard_match:
        lines = sql_text.splitlines()
        line_no = sql_text[: guard_match.start()].count("\n") + 1
        start = max(1, line_no - 3)
        end = min(len(lines), line_no + 3)
        context = "\n".join(
            f"{idx + 1:4d}: {lines[idx]}"
            for idx in range(start - 1, end)
        )
        message = (
            "SQL guard failed: detected forbidden '::bigint filter' pattern.\n"
            f"Context:\n{context}\n"
        )
        print(message, flush=True)
        append_output(err_path, "sql_guard", message)
        raise SystemExit("SQL guard failed; refusing to run psql.")

    lines = sql_text.splitlines()
    snippet_lines = []
    for idx, line in enumerate(lines, start=1):
        if "select 'inserted'" in line or "select 'updated'" in line:
            start = max(1, idx - 2)
            end = min(len(lines), idx + 2)
            snippet_lines = [
                f"{line_no:4d}: {lines[line_no - 1]}" for line_no in range(start, end + 1)
            ]
            break
    if snippet_lines:
        snippet = "\n".join(snippet_lines)
        print("SQL snippet:\n" + snippet, flush=True)
        append_output(out_path, "sql_snippet", snippet)

    output = run_psql(
        db_url,
        sql_path,
        from_file=True,
        label="stage_upsert",
        err_path=err_path,
        out_path=out_path,
    )
    if not keep_sql and os.environ.get("KEEP_SQL") != "1":
        try:
            os.unlink(sql_path)
        except OSError:
            pass

    counts = {
        "stage_count": 0,
        "deleted_existing": 0,
        "deleted_missing_markets": 0,
        "src_count": 0,
        "upserted_total": 0,
        "inserted": 0,
        "updated": 0,
        "price_changed": 0,
        "participant_changed": 0,
        "timestamp_only": 0,
        "unchanged": 0,
    }
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) >= 6 and all(part.strip().isdigit() for part in parts[:6]):
            counts["inserted"] = int(parts[0])
            counts["updated"] = int(parts[1])
            counts["price_changed"] = int(parts[2])
            counts["participant_changed"] = int(parts[3])
            counts["timestamp_only"] = int(parts[4])
            counts["unchanged"] = int(parts[5])
            counts["upserted_total"] = counts["inserted"] + counts["updated"]
            continue
        if len(parts) >= 2 and parts[0] in counts:
            try:
                counts[parts[0]] = int(parts[1])
            except ValueError:
                counts[parts[0]] = 0
    if counts["src_count"] == 0 and counts["stage_count"] > 0:
        counts["src_count"] = counts["stage_count"]
    return counts


def coverage_query(
    days_back: int,
    days_forward: int,
    league_ids: List[int],
    calendar_window: bool = False,
) -> str:
    league_filter = ""
    if league_ids:
        league_filter = f"league_id = any({sql_array(league_ids)}) and"
    return f"""
with fixtures_in_range as (
  select id
  from public.fixtures
  where {league_filter}
    {postgres_window_predicate(days_back, days_forward, '', calendar_window)}
), scoped as (
  select o.participant_id
  from public.odds_outcomes o
  join fixtures_in_range f on f.id = o.fixture_id
  where o.participant_type = 'player'
)
select
  coalesce(count(*), 0)::bigint as total,
  coalesce(count(*) filter (where participant_id is not null), 0)::bigint as mapped,
  coalesce(round(100.0 * count(*) filter (where participant_id is not null) / nullif(count(*),0), 2), 0) as mapped_pct
from scoped;
"""


def bookmaker_counts_query(
    days_back: int,
    days_forward: int,
    league_ids: List[int],
    calendar_window: bool = False,
) -> str:
    league_filter = ""
    if league_ids:
        league_filter = f"league_id = any({sql_array(league_ids)}) and"
    return f"""
select
  o.bookmaker_id,
  count(*)::bigint as rows
from public.odds_outcomes o
join public.fixtures f on f.id = o.fixture_id
where {league_filter}
  {postgres_window_predicate(days_back, days_forward, 'f', calendar_window)}
group by o.bookmaker_id
order by o.bookmaker_id;
"""


def parse_bookmaker_counts(output: str) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for line in (output or "").splitlines():
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        key = parts[0].strip()
        if not key:
            continue
        try:
            counts[key] = int(parts[1])
        except ValueError:
            continue
    return counts


def coverage_baseline_query(days_back: int, league_ids: List[int]) -> str:
    league_filter = ""
    if league_ids:
        league_filter = f"f.league_id = any({sql_array(league_ids)}) and"
    return f"""
with days as (
  select generate_series(current_date - interval '{days_back} days', current_date, interval '1 day')::date as day
), counts as (
  select
    d.day,
    coalesce((
      select count(*)
      from public.odds_outcomes o
      join public.fixtures f on f.id = o.fixture_id
      where {league_filter}
        o.participant_type = 'player'
        and (coalesce(o.last_updated_at, now()) at time zone 'Europe/London')::date = d.day
    ), 0) as total,
    coalesce((
      select count(*)
      from public.odds_outcomes o
      join public.fixtures f on f.id = o.fixture_id
      where {league_filter}
        o.participant_type = 'player'
        and o.participant_id is not null
        and (coalesce(o.last_updated_at, now()) at time zone 'Europe/London')::date = d.day
    ), 0) as mapped
  from days d
)
select coalesce(
  percentile_cont(0.5) within group (
    order by case when c.total = 0 then 0 else 100.0 * c.mapped / c.total end
  ),
  0
) as median_mapped_pct
from counts c;
"""


def _parse_starting_at(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    text_val = value.replace("T", " ").replace("Z", "")
    try:
        return datetime.fromisoformat(text_val)
    except Exception:
        return None


def _hours_bucket(hours: float) -> str:
    if hours < 0:
        return "<0h"
    if hours < 6:
        return "0-6h"
    if hours < 12:
        return "6-12h"
    if hours < 24:
        return "12-24h"
    if hours < 48:
        return "24-48h"
    if hours < 96:
        return "48-96h"
    if hours < 168:
        return "96-168h"
    return "168h+"


def verification_queries(
    days_back: int,
    days_forward: int,
    calendar_window: bool = False,
) -> List[str]:
    queries = []
    queries.append(
        f"""
select
  count(*) as total,
  count(*) filter (where participant_type='player' and participant_id is not null) as mapped_players
from public.odds_outcomes o
join public.fixtures f on f.id=o.fixture_id
where {postgres_window_predicate(days_back, days_forward, 'f', calendar_window)};
"""
    )
    queries.append(
        f"""
select market_key, line,
       count(distinct participant_id) filter (where participant_id is not null) as distinct_players
from public.odds_outcomes o
join public.fixtures f on f.id=o.fixture_id
where market_key in ('player_shots','player_shots_on_target')
  and {postgres_window_predicate(days_back, days_forward, 'f', calendar_window)}
group by market_key, line
order by market_key, distinct_players desc
limit 20;
"""
    )
    return queries


def retention_cleanup_query(
    days_back: int,
    days_forward: int,
    calendar_window: bool = False,
) -> str:
    start_expr = (
        f"date_trunc('day', now() at time zone 'utc') - interval '{days_back} days'"
        if calendar_window
        else f"(now() at time zone 'utc') - interval '{days_back} days'"
    )
    end_expr = (
        f"date_trunc('day', now() at time zone 'utc') + interval '{max(0, days_forward) + 1} days'"
        if calendar_window
        else f"(now() at time zone 'utc') + interval '{days_forward} days'"
    )
    return f"""
with deleted as (
  delete from public.odds_outcomes o
  using public.fixtures f
  where f.id = o.fixture_id
    and (
      f.starting_at < {start_expr}
      or f.starting_at >= {end_expr}
    )
  returning 1
)
select count(*)::bigint from deleted;
"""


def retention_snapshots_query(
    days_back: int,
    days_forward: int,
    max_age_days: int,
    calendar_window: bool = False,
) -> str:
    start_expr = (
        f"date_trunc('day', now() at time zone 'utc') - interval '{days_back} days'"
        if calendar_window
        else f"(now() at time zone 'utc') - interval '{days_back} days'"
    )
    end_expr = (
        f"date_trunc('day', now() at time zone 'utc') + interval '{max(0, days_forward) + 1} days'"
        if calendar_window
        else f"(now() at time zone 'utc') + interval '{days_forward} days'"
    )
    return f"""
with deleted as (
  delete from public.odds_snapshots s
  where s.pulled_at < (now() at time zone 'utc') - interval '{max_age_days} days'
     or exists (
       select 1
       from public.fixtures f
       where f.id = s.fixture_id
         and (
           f.starting_at < {start_expr}
           or f.starting_at >= {end_expr}
         )
     )
  returning 1
)
select count(*)::bigint from deleted;
"""


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--leagues", default="8,384", help="Comma-separated league IDs")
    parser.add_argument("--days-back", type=int, default=int(os.environ.get("ODDS_EXPORT_DAYS_BACK", "2")))
    parser.add_argument("--days-forward", type=int, default=14)
    parser.add_argument(
        "--calendar-window",
        action="store_true",
        help="Use complete UTC calendar days for the export window.",
    )
    parser.add_argument("--db", default=DB_PATH)
    parser.add_argument("--csv-out", default="/tmp/odds_outcomes_export.csv")
    parser.add_argument("--report-out", default="/tmp/odds_ingest_report.json")
    parser.add_argument("--progress-rows", type=int, default=10000)
    parser.add_argument("--progress-fixtures", type=int, default=100)
    parser.add_argument("--max-runtime-minutes", type=int, default=25)
    parser.add_argument("--keep-sql", action="store_true", help="Keep generated SQL file for debugging")
    parser.add_argument("--skip-coverage", action="store_true", help="Skip coverage queries after ingest")
    parser.add_argument("--skip-verification", action="store_true", help="Skip verification queries after ingest")
    parser.add_argument("--skip-retention", action="store_true", help="Skip retention cleanup after ingest")
    parser.add_argument("--retention-days-back", type=int, default=1)
    parser.add_argument("--retention-days-forward", type=int, default=14)
    parser.add_argument("--skip-retention-snapshots", action="store_true")
    parser.add_argument("--retention-snapshots-days", type=int, default=30)
    parser.add_argument(
        "--no-include-fixture-leagues",
        dest="include_fixture_leagues",
        action="store_false",
        help="Only use --leagues list (default includes leagues from upcoming fixtures).",
    )
    parser.set_defaults(include_fixture_leagues=True)
    args = parser.parse_args()

    # Every supported production publisher must hold the installed writer
    # admission and supply the matching quote/release transaction callback.
    # A direct CLI call without a mode used to expose canonical prices before
    # their exact verification and readable release were committed.
    atomic_mode = os.environ.get("ODDS_ATOMIC_PUBLISH_MODE", "").strip()
    if atomic_mode and atomic_mode not in {"p3", "delivery"}:
        raise SystemExit(
            "odds export requires ODDS_ATOMIC_PUBLISH_MODE=p3 or delivery "
            "under the corresponding installed locked runner"
        )

    if not DB_URL:
        raise SystemExit("Missing SUPABASE_DB_URL")
    if not os.path.exists(args.db):
        raise SystemExit(f"SQLite DB not found at {args.db}")

    start_time = time.time()
    start_iso = datetime.utcnow().isoformat() + "Z"
    max_runtime_seconds = max(0, int(args.max_runtime_minutes) * 60)

    conn = sqlite3.connect(args.db)
    raw_allowlist = (os.environ.get("ODDS_MARKET_ALLOWLIST") or "").strip()
    market_allowlist = load_market_allowlist()
    allowlist_enabled = market_allowlist is not None
    if not allowlist_enabled and os.environ.get("ALLOWLIST_BYPASS", "").lower() not in {"1", "true", "yes"}:
        raise SystemExit("Allowlist disabled. Set ALLOWLIST_BYPASS=1 to proceed.")
    if raw_allowlist:
        allowlist_source = "all" if raw_allowlist.lower() in {"all", "*"} else "env"
    else:
        allowlist_source = "default"
    if allowlist_enabled:
        print(
            f"Market allowlist enabled ({allowlist_source}): {','.join(sorted(market_allowlist))}",
            flush=True,
        )
    else:
        print(f"Market allowlist bypassed (ODDS_MARKET_ALLOWLIST={raw_allowlist or 'unset'})", flush=True)
    league_ids = parse_league_ids(args.leagues)
    fixture_league_ids = (
        fetch_fixture_league_ids(conn, args.days_back, args.days_forward, args.calendar_window)
        if args.include_fixture_leagues
        else []
    )
    effective_leagues = sorted({*league_ids, *fixture_league_ids})
    publication_bookmaker_ids = load_publication_bookmaker_ids() if atomic_mode else []

    held_fixture_ids = [row["fixture_id"] for row in prematch_holds(conn)] if args.calendar_window else []
    fixture_count = 0
    shot_market_threshold = float(os.environ.get("SHOT_MARKET_MIN_FIXTURE_PCT", "0.5"))
    shot_market_keys = ("team_shots", "team_shots_on_target", "match_shots", "match_shots_on_target")
    if effective_leagues:
        placeholders = ",".join("?" for _ in effective_leagues)
        start_dt, end_dt = sqlite_window_bounds(args.days_back, args.days_forward, args.calendar_window)
        fixture_count = conn.execute(
            f"""
            select count(*)
            from fixtures
            where datetime(starting_at) >= ? and datetime(starting_at) < ?
              and league_id in ({placeholders})
            """,
            [start_dt, end_dt, *effective_leagues],
        ).fetchone()[0]

    total_rows_all = 0
    total_rows_estimate = 0
    sqlite_bookmaker_counts: Dict[str, int] = {}
    if effective_leagues:
        placeholders = ",".join("?" for _ in effective_leagues)
        start_dt, end_dt = sqlite_window_bounds(args.days_back, args.days_forward, args.calendar_window)
        total_rows_all = conn.execute(
            f"""
            select count(*)
            from odds_outcomes o
            join fixtures f on f.id = o.fixture_id
            where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
              and f.league_id in ({placeholders})
            """,
            [start_dt, end_dt, *effective_leagues],
        ).fetchone()[0]
        market_clause, market_params = market_clause_and_params(market_allowlist)
        total_rows_estimate = conn.execute(
            f"""
            select count(*)
            from odds_outcomes o
            join fixtures f on f.id = o.fixture_id
            where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
              and f.league_id in ({placeholders})
              {market_clause}
            """,
            [start_dt, end_dt, *effective_leagues, *market_params],
        ).fetchone()[0]
        sqlite_bookmaker_counts = fetch_sqlite_bookmaker_counts(
            conn,
            effective_leagues,
            args.days_back,
            args.days_forward,
            market_allowlist,
            args.calendar_window,
        )

    market_stats: List[Dict[str, object]] = []
    stored_by_market: Dict[str, int] = {}
    dropped_by_allowlist: Dict[str, int] = {}
    shot_market_coverage: List[Dict[str, object]] = []
    shot_coverage_by_day: List[Dict[str, object]] = []
    shot_coverage_by_hours: List[Dict[str, object]] = []
    warnings: List[str] = []
    if effective_leagues:
        placeholders = ",".join("?" for _ in effective_leagues)
        start_dt, end_dt = sqlite_window_bounds(args.days_back, args.days_forward, args.calendar_window)
        market_clause, market_params = market_clause_and_params(market_allowlist)
        rows = conn.execute(
            f"""
            select o.market_key,
                   count(*) as outcomes,
                   count(distinct o.fixture_id) as fixtures_with_odds
            from odds_outcomes o
            join fixtures f on f.id = o.fixture_id
            where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
              and f.league_id in ({placeholders})
              {market_clause}
            group by o.market_key
            order by outcomes desc
            limit 30
            """,
            [start_dt, end_dt, *effective_leagues, *market_params],
        ).fetchall()
        market_stats = [
            {
                "market_key": row[0],
                "rows": int(row[1] or 0),
                "fixtures_with_odds": int(row[2] or 0),
            }
            for row in rows
        ]
        stored_rows = conn.execute(
            f"""
            select o.market_key, count(*) as outcomes
            from odds_outcomes o
            join fixtures f on f.id = o.fixture_id
            where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
              and f.league_id in ({placeholders})
              {market_clause}
            group by o.market_key
            order by o.market_key
            """,
            [start_dt, end_dt, *effective_leagues, *market_params],
        ).fetchall()
        stored_by_market = {row[0]: int(row[1] or 0) for row in stored_rows}
        shot_rows = conn.execute(
            f"""
            select o.market_key, count(distinct o.fixture_id) as fixtures_with_odds
            from odds_outcomes o
            join fixtures f on f.id = o.fixture_id
            where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
              and f.league_id in ({placeholders})
              and o.market_key in ({','.join('?' for _ in shot_market_keys)})
            group by o.market_key
            order by o.market_key
            """,
            [start_dt, end_dt, *effective_leagues, *shot_market_keys],
        ).fetchall()
        shot_map = {row[0]: int(row[1] or 0) for row in shot_rows}
        for key in shot_market_keys:
            fixtures_with_odds = shot_map.get(key, 0)
            pct = (fixtures_with_odds / fixture_count) if fixture_count else 0.0
            shot_market_coverage.append(
                {
                    "market_key": key,
                    "fixtures_with_odds": fixtures_with_odds,
                    "fixtures_in_window": fixture_count,
                    "coverage_pct": round(pct * 100.0, 2),
                }
            )
            if fixture_count and pct < shot_market_threshold:
                warnings.append(
                    f"Low {key} coverage: {fixtures_with_odds}/{fixture_count} fixtures "
                    f"({pct:.0%} < {shot_market_threshold:.0%})"
                )
        if fixture_count:
            fixtures = conn.execute(
                f"""
                select id, starting_at
                from fixtures
                where datetime(starting_at) >= ? and datetime(starting_at) < ?
                  and league_id in ({placeholders})
                """,
                [start_dt, end_dt, *effective_leagues],
            ).fetchall()
            fixture_ids = [row[0] for row in fixtures]
            fixture_markets: Dict[int, List[str]] = {}
            if fixture_ids:
                odds_rows = conn.execute(
                    f"""
                    select distinct fixture_id, market_key
                    from odds_outcomes
                    where fixture_id in ({','.join('?' for _ in fixture_ids)})
                      and market_key in ({','.join('?' for _ in shot_market_keys)})
                    """,
                    [*fixture_ids, *shot_market_keys],
                ).fetchall()
                for fixture_id, market_key in odds_rows:
                    fixture_markets.setdefault(int(fixture_id), []).append(str(market_key))

            day_totals: Dict[str, int] = {}
            day_market: Dict[Tuple[str, str], int] = {}
            bucket_totals: Dict[str, int] = {}
            bucket_market: Dict[Tuple[str, str], int] = {}
            now = datetime.utcnow()
            for fixture_id, starting_at in fixtures:
                fixture_dt = _parse_starting_at(str(starting_at) if starting_at else "")
                if not fixture_dt:
                    continue
                day_key = fixture_dt.date().isoformat()
                hours_to_kickoff = (fixture_dt - now).total_seconds() / 3600.0
                bucket_key = _hours_bucket(hours_to_kickoff)
                day_totals[day_key] = day_totals.get(day_key, 0) + 1
                bucket_totals[bucket_key] = bucket_totals.get(bucket_key, 0) + 1
                market_keys = fixture_markets.get(int(fixture_id), [])
                for key in shot_market_keys:
                    if key in market_keys:
                        day_market[(day_key, key)] = day_market.get((day_key, key), 0) + 1
                        bucket_market[(bucket_key, key)] = bucket_market.get((bucket_key, key), 0) + 1

            for day_key, total in sorted(day_totals.items()):
                for key in shot_market_keys:
                    fixtures_with_odds = day_market.get((day_key, key), 0)
                    pct = (fixtures_with_odds / total) if total else 0.0
                    shot_coverage_by_day.append(
                        {
                            "day": day_key,
                            "market_key": key,
                            "fixtures_in_window": total,
                            "fixtures_with_odds": fixtures_with_odds,
                            "coverage_pct": round(pct * 100.0, 2),
                        }
                    )

            bucket_order = ["<0h", "0-6h", "6-12h", "12-24h", "24-48h", "48-96h", "96-168h", "168h+"]
            for bucket_key in bucket_order:
                total = bucket_totals.get(bucket_key, 0)
                if total == 0:
                    continue
                for key in shot_market_keys:
                    fixtures_with_odds = bucket_market.get((bucket_key, key), 0)
                    pct = (fixtures_with_odds / total) if total else 0.0
                    shot_coverage_by_hours.append(
                        {
                            "hours_bucket": bucket_key,
                            "market_key": key,
                            "fixtures_in_window": total,
                            "fixtures_with_odds": fixtures_with_odds,
                            "coverage_pct": round(pct * 100.0, 2),
                        }
                    )
        if allowlist_enabled:
            allowlist_list = sorted(market_allowlist)
            dropped_rows = conn.execute(
                f"""
                select o.market_key, count(*) as outcomes
                from odds_outcomes o
                join fixtures f on f.id = o.fixture_id
                where datetime(f.starting_at) >= ? and datetime(f.starting_at) < ?
                  and f.league_id in ({placeholders})
                  and o.market_key not in ({','.join('?' for _ in allowlist_list)})
                group by o.market_key
                order by o.market_key
                """,
                [start_dt, end_dt, *effective_leagues, *allowlist_list],
            ).fetchall()
            dropped_by_allowlist = {row[0]: int(row[1] or 0) for row in dropped_rows}

    print(
        f"Exporting odds_outcomes fixtures={fixture_count} leagues={len(effective_leagues)} window_days={args.days_forward}",
        flush=True,
    )

    total_rows, partial_run, last_fixture_id = build_outcomes_csv(
        conn,
        effective_leagues,
        market_allowlist,
        args.days_back,
        args.days_forward,
        Path(args.csv_out),
        args.progress_rows,
        args.progress_fixtures,
        total_rows_estimate,
        fixture_count,
        max_runtime_seconds,
        LINE_MARKET_KEYS,
        args.calendar_window,
    )
    conn.close()

    print(f"CSV build complete rows={total_rows} partial_run={partial_run}", flush=True)
    if partial_run:
        print(
            f"Runtime guard hit (>{args.max_runtime_minutes} min). "
            f"Last fixture_id exported: {last_fixture_id}",
            flush=True,
        )
    invalid_goals_over_under = 0
    if effective_leagues:
        validation_conn = sqlite3.connect(args.db)
        try:
            invalid_goals_over_under = count_invalid_goals_over_under(
                validation_conn,
                effective_leagues,
                args.days_back,
                args.days_forward,
                args.calendar_window,
            )
        finally:
            validation_conn.close()
        if invalid_goals_over_under:
            raise SystemExit(
                f"Invalid goals_over_under rows detected in SQLite: {invalid_goals_over_under}. "
                "selection_key must be over/under and line must be non-null."
            )

    league_label = str(effective_leagues[0]) if len(effective_leagues) == 1 else "multi"
    err_path = f"/tmp/psql_err_{league_label}.txt"
    out_path = f"/tmp/psql_out_{league_label}.txt"
    Path(err_path).touch(exist_ok=True)
    Path(out_path).touch(exist_ok=True)
    csv_head_path = Path(f"/tmp/odds_outcomes_head_{league_label}.csv")
    csv_summary_path = Path(f"/tmp/odds_outcomes_summary_{league_label}.json")
    csv_summary_data: Optional[Dict[str, object]] = None
    try:
        write_csv_head(Path(args.csv_out), csv_head_path, max_lines=200)
        write_csv_summary(Path(args.csv_out), csv_summary_path, top_n=50)
        print(f"Wrote CSV head to {csv_head_path}", flush=True)
        print(f"Wrote CSV summary to {csv_summary_path}", flush=True)
        csv_summary_data = json.loads(Path(csv_summary_path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"Failed to write CSV proof artifacts: {exc}", flush=True)

    counts = {
        "stage_count": 0,
        "deleted_existing": 0,
        "deleted_missing_markets": 0,
        "src_count": 0,
        "upserted_total": 0,
        "inserted": 0,
        "updated": 0,
        "price_changed": 0,
        "participant_changed": 0,
        "timestamp_only": 0,
        "unchanged": 0,
    }
    ingest_ok = True
    error_stage: Optional[str] = None
    error_message: Optional[str] = None
    psql_err_tail = ""
    psql_out_tail = ""
    atomic_context = None
    try:
        if atomic_mode:
            if partial_run:
                raise RuntimeError("atomic odds publication refuses a partial CSV export")
            from odds_atomic_publication import AtomicOddsPublication

            atomic_context = AtomicOddsPublication(
                atomic_mode, DB_URL, Path(args.db), effective_leagues,
                Path(os.environ.get(
                    "ODDS_QUOTE_VERIFICATION_SPOOL_DIR",
                    "/var/lib/odds-sync/quote-verifications",
                )),
            )
            with atomic_context.phase_step("prepare"):
                atomic_context.prepare()
        counts = stage_and_upsert(
            DB_URL,
            Path(args.csv_out),
            league_label,
            effective_leagues,
            args.days_back,
            args.days_forward,
            market_allowlist,
            args.keep_sql,
            err_path,
            out_path,
            args.calendar_window,
            atomic_context=atomic_context,
            complete_snapshot=bool(atomic_mode),
            publication_bookmaker_ids=publication_bookmaker_ids,
            held_fixture_ids=held_fixture_ids,
        )
        if atomic_context is not None:
            atomic_context.mark_committed()
            with atomic_context.phase_step("post_commit_finalization"):
                atomic_context.finalize()
        print(
            f"Stage count={counts['stage_count']} src_count={counts['src_count']} inserted={counts['inserted']} "
            f"updated={counts['updated']} unchanged={counts['unchanged']}",
            flush=True,
        )
    except Exception as exc:
        ingest_ok = False
        error_stage = (
            "post_commit_finalization"
            if atomic_context is not None and atomic_context.committed
            else "stage_upsert"
        )
        error_message = re.sub(r"postgres(?:ql)?://[^\s\"\']+", "[redacted database URL]", str(exc))
        psql_err_tail = tail_text(err_path)
        psql_out_tail = tail_text(out_path)
        print(f"Stage upsert failed: {error_message}", flush=True)
    finally:
        if atomic_context is not None:
            atomic_context.close()

    retention_deleted = 0
    if ingest_ok and not args.skip_retention:
        retention_sql = retention_cleanup_query(
            args.retention_days_back,
            args.retention_days_forward,
            args.calendar_window,
        )
        try:
            retention_out = run_psql(
                DB_URL,
                retention_sql,
                label="retention_cleanup",
                err_path=err_path,
                out_path=out_path,
            )
            retention_deleted = int(retention_out.strip()) if retention_out else 0
        except subprocess.CalledProcessError as exc:
            print(f"retention cleanup failed; continuing: {exc}", flush=True)
        except ValueError:
            retention_deleted = 0

    snapshots_deleted = 0
    if ingest_ok and not args.skip_retention_snapshots:
        snapshots_sql = retention_snapshots_query(
            args.retention_days_back,
            args.retention_days_forward,
            args.retention_snapshots_days,
            args.calendar_window,
        )
        try:
            snapshots_out = run_psql(
                DB_URL,
                snapshots_sql,
                label="retention_snapshots",
                err_path=err_path,
                out_path=out_path,
            )
            snapshots_deleted = int(snapshots_out.strip()) if snapshots_out else 0
        except subprocess.CalledProcessError as exc:
            print(f"retention snapshots failed; continuing: {exc}", flush=True)
        except ValueError:
            snapshots_deleted = 0

    supabase_bookmaker_counts: Dict[str, int] = {}
    if ingest_ok:
        try:
            bookmaker_out = run_psql(
                DB_URL,
                bookmaker_counts_query(
                    args.days_back,
                    args.days_forward,
                    effective_leagues,
                    args.calendar_window,
                ),
                label="bookmaker_counts",
                err_path=err_path,
                out_path=out_path,
            )
            supabase_bookmaker_counts = parse_bookmaker_counts(bookmaker_out)
        except subprocess.CalledProcessError as exc:
            print(f"bookmaker counts failed; continuing: {exc}", flush=True)

    coverage_total = 0
    coverage_mapped = 0
    coverage_pct = 0.0
    if ingest_ok and not args.skip_coverage:
        coverage_sql = coverage_query(
            args.days_back,
            args.days_forward,
            effective_leagues,
            args.calendar_window,
        )
        try:
            coverage_out = run_psql(
                DB_URL,
                coverage_sql,
                label="coverage",
                err_path=err_path,
                out_path=out_path,
            )
            coverage_parts = coverage_out.split("\t") if coverage_out else ["0", "0", "0"]
            try:
                coverage_total = int(coverage_parts[0])
            except ValueError:
                coverage_total = 0
            try:
                coverage_mapped = int(coverage_parts[1])
            except ValueError:
                coverage_mapped = 0
            try:
                coverage_pct = float(coverage_parts[2])
            except ValueError:
                coverage_pct = 0.0
        except subprocess.CalledProcessError as exc:
            print(f"coverage failed; continuing: {exc}", flush=True)

    coverage_baseline_pct = 0.0
    if ingest_ok and not args.skip_coverage:
        baseline_sql = coverage_baseline_query(6, effective_leagues)
        try:
            baseline_out = run_psql(
                DB_URL,
                baseline_sql,
                label="coverage_baseline",
                err_path=err_path,
                out_path=out_path,
            )
            coverage_baseline_pct = float(baseline_out.strip()) if baseline_out else 0.0
        except subprocess.CalledProcessError as exc:
            print(f"coverage_baseline failed; continuing: {exc}", flush=True)
        except ValueError:
            coverage_baseline_pct = 0.0

    print(
        f"Coverage total={coverage_total} mapped={coverage_mapped} "
        f"pct={coverage_pct} baseline_pct={coverage_baseline_pct}",
        flush=True,
    )

    verification_outputs: List[str] = []
    if ingest_ok and not args.skip_verification:
        for idx, query in enumerate(
            verification_queries(args.days_back, args.days_forward, args.calendar_window),
            start=1,
        ):
            print(f"Verification query {idx} output:", flush=True)
            try:
                out = run_psql(
                    DB_URL,
                    query,
                    label=f"verification_{idx}",
                    err_path=err_path,
                    out_path=out_path,
                )
                verification_outputs.append(out)
                print(out, flush=True)
            except subprocess.CalledProcessError as exc:
                print(f"verification {idx} failed; continuing: {exc}", flush=True)
                verification_outputs.append("")

    end_time = time.time()
    end_iso = datetime.utcnow().isoformat() + "Z"
    allowlist_dropped_rows = 0
    allowlist_enabled = market_allowlist is not None
    if allowlist_enabled:
        allowlist_dropped_rows = max(0, total_rows_all - total_rows_estimate)

    sync_report: Optional[Dict[str, object]] = None
    sync_report_path = os.environ.get("ODDS_SYNC_REPORT_PATH")
    if sync_report_path:
        sync_path = Path(sync_report_path)
        if sync_path.exists():
            try:
                sync_report = json.loads(sync_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                print(f"Failed to parse sync report {sync_report_path}: {exc}", flush=True)

    report = {
        "ok": ingest_ok,
        "publication_committed": (
            atomic_context.committed if atomic_context is not None else ingest_ok
        ),
        "total_rows": total_rows,
        "atomic_publish_mode": atomic_mode or None,
        "atomic_pool_mode": getattr(atomic_context, "pool_mode", None),
        "atomic_quote_verification": (
            atomic_context.quote_report if atomic_context is not None else None
        ),
        "atomic_identity_isolation": (
            atomic_context.identity_report if atomic_context is not None else None
        ),
        "fixture_delivery_odds_sync": (
            atomic_context.release_report if atomic_context is not None else None
        ),
        "error_stage": error_stage,
        "error_message": error_message,
        "publication_failed_phase": (
            atomic_context.phase_trace.failed_phase if atomic_context is not None else None
        ),
        "publication_phase_timings": (
            atomic_context.phase_trace.timings if atomic_context is not None else []
        ),
        "psql_err_tail": psql_err_tail,
        "psql_out_tail": psql_out_tail,
        "csv_summary": csv_summary_data,
        "sqlite_rows_by_bookmaker": sqlite_bookmaker_counts,
        "csv_rows_by_bookmaker": (
            (csv_summary_data or {}).get("rows_by_bookmaker_id", {}) if csv_summary_data else {}
        ),
        "supabase_rows_by_bookmaker": supabase_bookmaker_counts,
        "start_time": start_iso,
        "end_time": end_iso,
        "runtime_seconds": round(end_time - start_time, 2),
        "days_back": args.days_back,
        "window_days": args.days_forward,
        "window_kind": "calendar" if args.calendar_window else "rolling",
        "fixture_count": fixture_count,
        "fixtures_in_window": fixture_count,
        "market_stats": market_stats,
        "shot_market_coverage": shot_market_coverage,
        "shot_coverage_by_day": shot_coverage_by_day,
        "shot_coverage_by_hours": shot_coverage_by_hours,
        "warnings": warnings,
        "errors": [],
        "allowlist_enabled": allowlist_enabled,
        "allowlist_keys": sorted(market_allowlist) if allowlist_enabled else None,
        "allowlist_source": allowlist_source,
        "allowlist_dropped_rows": allowlist_dropped_rows,
        "publication_bookmaker_ids": publication_bookmaker_ids,
        "complete_snapshot_reconciliation": bool(atomic_mode),
        "prematch_hold_fixture_ids": held_fixture_ids,
        "dropped_by_allowlist": dropped_by_allowlist,
        "stored_by_market": stored_by_market,
        "sync_report": sync_report,
        "league_ids": effective_leagues,
        "league_id": effective_leagues[0] if len(effective_leagues) == 1 else None,
        "sqlite_rows_total": total_rows_all,
        "sqlite_rows_filtered": total_rows_estimate,
        "sqlite_rows_exported": total_rows,
        "rows_exported_csv": total_rows,
        "invalid_goals_over_under": invalid_goals_over_under,
        "copy_rows": counts.get("stage_count", 0),
        "rows_copied": counts.get("stage_count", 0),
        "deleted_existing_rows": counts.get("deleted_existing", 0),
        "deleted_missing_markets": counts.get("deleted_missing_markets", 0),
        "inserted_rows": counts.get("inserted", 0),
        "rows_inserted": counts.get("inserted", 0),
        "updated_rows": counts.get("updated", 0),
        "rows_updated": counts.get("updated", 0),
        "price_changed_rows": counts.get("price_changed", 0),
        "participant_changed_rows": counts.get("participant_changed", 0),
        "timestamp_only_changed_rows": counts.get("timestamp_only", 0),
        "unchanged_rows": counts.get("unchanged", 0),
        "rows_unchanged_skipped": counts.get("unchanged", 0),
        "partial_run": partial_run,
        "last_fixture_id": last_fixture_id,
        "psql_ok": os.environ.get("PSQL_OK"),
        "coverage": {
            "total": coverage_total,
            "mapped": coverage_mapped,
            "mapped_pct": coverage_pct,
            "baseline_pct": coverage_baseline_pct,
        },
        "retention": {
            "days_back": args.retention_days_back,
            "days_forward": args.retention_days_forward,
            "deleted_rows": retention_deleted,
        },
        "snapshots_retention": {
            "max_age_days": args.retention_snapshots_days,
            "deleted_rows": snapshots_deleted,
        },
        "csv_head_path": str(csv_head_path),
        "csv_summary_path": str(csv_summary_path),
        "psql_err_path": err_path,
        "psql_out_path": out_path,
        "rest_ok": os.environ.get("REST_OK"),
        "rest_http": os.environ.get("REST_HTTP"),
        "verification": verification_outputs,
    }

    Path(args.report_out).write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(
        "Ingest summary: rows_exported="
        f"{total_rows} inserted={counts.get('inserted', 0)} "
        f"updated={counts.get('updated', 0)} unchanged={counts.get('unchanged', 0)} "
        f"runtime_sec={report['runtime_seconds']}",
        flush=True,
    )

    if not ingest_ok:
        error_path = f"/tmp/odds_ingest_error_{league_label}.txt"
        error_payload = [
            f"stage={error_stage or 'unknown'}",
            f"error={error_message or 'unknown'}",
        ]
        if psql_err_tail:
            error_payload.append("psql_err_tail:")
            error_payload.append(psql_err_tail)
        if psql_out_tail:
            error_payload.append("psql_out_tail:")
            error_payload.append(psql_out_tail)
        Path(error_path).write_text("\n".join(error_payload), encoding="utf-8")
        raise SystemExit("odds ingest failed")


if __name__ == "__main__":
    main()
