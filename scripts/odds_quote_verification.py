#!/usr/bin/env python3
"""Publish exact provider quote-observation evidence after canonical export."""

from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import re
import sqlite3
import socket
from contextlib import closing
from decimal import Decimal, InvalidOperation
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List

try:
    from .export_odds_to_supabase_psql import SETTLED_FIXTURE_STATUSES_SQL
except ImportError:  # Direct invocation from scripts/vps/run_odds_delivery.sh.
    from export_odds_to_supabase_psql import SETTLED_FIXTURE_STATUSES_SQL

SCHEMA_VERSION = 1
SOURCE = "odds_api_provider_response"
RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{5,179}$")


def iso_utc(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    else:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def observation_from_row(row: Dict[str, Any], observed_at: str) -> Dict[str, Any]:
    return {
        "fixture_id": int(row["fixture_id"]),
        "bookmaker_id": int(row["bookmaker_id"]),
        "market_key": str(row["market_key"]),
        "selection_key": str(row["selection_key"]),
        "participant_type": row.get("participant_type"),
        "participant_id": row.get("participant_id"),
        "line": row.get("line"),
        "price_decimal": float(row["price_decimal"]),
        "source_last_updated_at": iso_utc(row.get("last_updated_at")),
        "observed_at": iso_utc(observed_at),
    }


def is_verifiable_quote_row(row: Dict[str, Any]) -> bool:
    try:
        price = float(row["price_decimal"])
    except (KeyError, TypeError, ValueError):
        return False
    return math.isfinite(price) and 1 < price <= 500


def deduplicate_observations(quotes: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    latest: Dict[tuple[Any, ...], Dict[str, Any]] = {}
    for quote in quotes:
        identity = (
            quote.get("fixture_id"), quote.get("bookmaker_id"),
            quote.get("market_key"), quote.get("selection_key"),
            quote.get("participant_type") or "team",
            quote.get("participant_id") if quote.get("participant_id") is not None else 0,
            quote.get("line") if quote.get("line") is not None else -9999,
        )
        current = latest.get(identity)
        if current is None or str(quote.get("observed_at")) > str(current.get("observed_at")):
            latest[identity] = quote
    return list(latest.values())


def write_observation_document(
    path: Path,
    *,
    run_id: str,
    lane: str,
    quotes: Iterable[Dict[str, Any]],
    errors: Iterable[str] = (),
    offer_evidence: Dict[str, Any] | None = None,
    snapshots: Iterable[Dict[str, Any]] = (),
) -> None:
    if not RUN_ID_RE.fullmatch(run_id):
        raise ValueError("invalid verification run id")
    document = {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "run_id": run_id,
        "lane": lane,
        "generated_at": iso_utc(utc_now()),
        "quotes": deduplicate_observations(quotes),
        "snapshots": list(snapshots),
        "errors": list(errors),
    }
    if offer_evidence is not None:
        document["offer_evidence"] = offer_evidence
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    if path.suffix == ".gz":
        with gzip.open(temporary, "wt", encoding="utf-8") as handle:
            json.dump(document, handle, separators=(",", ":"), sort_keys=True)
    else:
        temporary.write_text(json.dumps(document, separators=(",", ":"), sort_keys=True), encoding="utf-8")
    os.replace(temporary, path)
CUSTOMER_MARKETS = {
    "moneyline", "double_chance", "draw_no_bet", "goals_over_under",
    "goals_over_under_first_half", "btts", "match_shots",
    "match_shots_on_target", "team_shots", "team_shots_on_target",
    "team_total_goals", "player_shots", "player_shots_on_target",
    "player_fouls_committed", "player_fouls_drawn", "player_to_score",
    "player_to_assist", "player_to_score_or_assist", "player_card",
    "player_tackles", "player_goalkeeper_saves",
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def load_document(path: Path) -> Dict[str, Any]:
    if ".json.gz" in path.name:
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            return json.load(handle)
    return json.loads(path.read_text(encoding="utf-8"))


def validate_document(document: Dict[str, Any]) -> List[Dict[str, Any]]:
    if (
        document.get("schema_version") != SCHEMA_VERSION
        or document.get("source") != SOURCE
        or not isinstance(document.get("run_id"), str)
        or not RUN_ID_RE.fullmatch(document["run_id"])
        or not isinstance(document.get("quotes"), list)
    ):
        raise ValueError("invalid provider-observation document")
    now = utc_now()
    identities = set()
    quotes: List[Dict[str, Any]] = []
    for index, quote in enumerate(document["quotes"]):
        try:
            observed = datetime.fromisoformat(str(quote["observed_at"]).replace("Z", "+00:00"))
            if observed.tzinfo is None:
                observed = observed.replace(tzinfo=timezone.utc)
            fixture_id = int(quote["fixture_id"])
            bookmaker_id = int(quote["bookmaker_id"])
            price = float(quote["price_decimal"])
            market_key = str(quote["market_key"])
            selection_key = str(quote["selection_key"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"malformed quote observation at index {index}") from exc
        participant_id = quote.get("participant_id")
        line = quote.get("line")
        if (
            fixture_id < 1 or bookmaker_id < 1
            or not 1 <= len(market_key) <= 100
            or not 1 <= len(selection_key) <= 300
            or not 1 < price <= 500
            or observed < now - timedelta(days=7)
            or observed > now + timedelta(minutes=2)
            or (participant_id is not None and int(participant_id) < 0)
        ):
            raise ValueError(f"invalid quote observation at index {index}")
        identity = (
            fixture_id, bookmaker_id, market_key, selection_key,
            quote.get("participant_type") or "team",
            int(participant_id) if participant_id is not None else 0,
            float(line) if line is not None else -9999.0,
        )
        if identity in identities:
            raise ValueError(f"duplicate normalized quote identity at index {index}")
        identities.add(identity)
        quotes.append(quote)
    return quotes


# The P3 matcher and its evidence tests still use the original helper names.
_load = load_document
_validate = validate_document


def _decimal_key(value: Any) -> str:
    try:
        return format(Decimal(str(value)).normalize(), "f")
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"invalid decimal identity value: {value!r}") from exc


def _timestamp_key(value: Any) -> str | None:
    if value in (None, ""):
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _quote_key(quote: Dict[str, Any]) -> tuple[Any, ...]:
    return (
        int(quote["fixture_id"]), int(quote["bookmaker_id"]), str(quote["market_key"]),
        str(quote["selection_key"]), quote.get("participant_type") or "team",
        int(quote["participant_id"]) if quote.get("participant_id") is not None else 0,
        _decimal_key(quote["line"]) if quote.get("line") is not None else "-9999",
        _decimal_key(quote["price_decimal"]), _timestamp_key(quote.get("source_last_updated_at")),
    )


def current_customer_quotes(
    sqlite_db: Path,
    quotes: List[Dict[str, Any]],
    league_ids: List[int],
) -> List[Dict[str, Any]]:
    """Keep only observations that are still the local canonical customer quote."""
    fixture_ids = sorted({int(quote["fixture_id"]) for quote in quotes})
    canonical: set[tuple[Any, ...]] = set()
    accepted = {}
    uri = f"file:{sqlite_db.resolve(strict=True)}?mode=ro"
    with sqlite3.connect(uri, uri=True) as connection:
        has_clock = connection.execute(
            "select 1 from sqlite_master where type='table' and name='odds_snapshot_clock'"
        ).fetchone()
        for offset in range(0, len(fixture_ids), 400):
            chunk = fixture_ids[offset : offset + 400]
            fixture_slots = ",".join("?" for _ in chunk)
            if has_clock:
                for fixture, book, started in connection.execute(
                    f"select fixture_id, book, requested_at from odds_snapshot_clock where fixture_id in ({fixture_slots})", chunk
                ):
                    accepted[fixture, book] = started
            league_slots = ",".join("?" for _ in league_ids)
            league_clause = f"and f.league_id in ({league_slots})" if league_ids else ""
            rows = connection.execute(
                f"""
                select o.fixture_id, o.bookmaker_id, o.market_key, o.selection_key,
                       coalesce(nullif(o.participant_type, ''), 'team'),
                       coalesce(o.participant_id, 0), o.line, o.price_decimal,
                       o.last_updated_at
                from odds_outcomes o
                join fixtures f on f.id = o.fixture_id
                where o.fixture_id in ({fixture_slots})
                  {league_clause}
                """,
                [*chunk, *league_ids],
            )
            for row in rows:
                if row[2] not in CUSTOMER_MARKETS:
                    continue
                canonical.add((
                    int(row[0]), int(row[1]), str(row[2]), str(row[3]), row[4] or "team",
                    int(row[5] or 0), _decimal_key(row[6]) if row[6] is not None else "-9999",
                    _decimal_key(row[7]), _timestamp_key(row[8]),
                ))
    # A delayed stage may carry the same decimal and revision. Only its own
    # accepted poll can renew evidence, never the time it was replayed.
    return [
        quote for quote in quotes
        if quote.get("market_key") in CUSTOMER_MARKETS and _quote_key(quote) in canonical
        and accepted.get((quote["fixture_id"], quote["bookmaker_id"])) == quote.get("requested_at")
    ]


def partition_customer_quotes(
    connection,
    eligible: List[Dict[str, Any]],
) -> tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Use the exporter's canonical fixture state and kickoff for this batch."""
    fixture_ids = sorted({int(quote["fixture_id"]) for quote in eligible})
    fixture_state: Dict[int, tuple[bool, datetime | None]] = {}
    with connection.cursor() as cursor:
        for offset in range(0, len(fixture_ids), 400):
            chunk = fixture_ids[offset : offset + 400]
            cursor.execute(f"""
                select f.id, f.starting_at,
                  (upper(regexp_replace(coalesce(f.status, ''), '[^A-Z0-9]+', '_', 'g'))
                       in ({SETTLED_FIXTURE_STATUSES_SQL})
                   or upper(regexp_replace(coalesce(f.status_code, ''), '[^A-Z0-9]+', '_', 'g'))
                       in ({SETTLED_FIXTURE_STATUSES_SQL})
                   or (f.home_score is not null and f.away_score is not null
                       and f.starting_at < (now() at time zone 'utc'))) as is_settled,
                  (f.starting_at <= now()) as kickoff_passed
                from public.fixtures f where f.id = any(%s)
                """, (chunk,))
            rows = cursor.fetchall()
            found = {int(row[0]) for row in rows}
            if found != set(chunk):
                raise RuntimeError(f"canonical fixture lookup incomplete: {len(found)} of {len(chunk)}")
            for fixture_id, kickoff, settled, kickoff_passed in rows:
                if (settled or kickoff_passed) and kickoff is None:
                    raise RuntimeError(f"canonical kickoff unavailable for frozen fixture {fixture_id}")
                fixture_state[int(fixture_id)] = (bool(settled or kickoff_passed), kickoff)
    future = []
    frozen = []
    for quote in eligible:
        is_frozen, kickoff = fixture_state[int(quote["fixture_id"])]
        if not is_frozen:
            future.append(quote)
        elif datetime.fromisoformat(_timestamp_key(quote["observed_at"])) < kickoff:
            frozen.append(quote)
    return future, frozen


def record_document(connection, document: Dict[str, Any]) -> Dict[str, int]:
    from psycopg2.extras import Json

    quotes = validate_document(document)
    totals = {"supplied": 0, "matched": 0, "written": 0}
    with connection.cursor() as cursor:
        for offset in range(0, len(quotes), 500):
            batch = quotes[offset : offset + 500]
            cursor.execute(
                "select * from public.odds_quote_verifications_record(%s::text, %s::jsonb)",
                (document["run_id"], Json(batch)),
            )
            supplied, matched, written = cursor.fetchone()
            totals["supplied"] += int(supplied)
            totals["matched"] += int(matched)
            totals["written"] += int(written)
    if totals["supplied"] != len(quotes):
        raise RuntimeError("verification writer supplied-count mismatch")
    return totals


def record_spool(
    spool_dir: Path,
    database_url: str,
    sqlite_db: Path,
    league_ids: List[int],
) -> Dict[str, int]:
    import psycopg2

    pending = spool_dir / "pending"
    processed = spool_dir / "processed"
    pending.mkdir(parents=True, exist_ok=True)
    processed.mkdir(parents=True, exist_ok=True)
    stale_claim_cutoff = utc_now() - timedelta(minutes=30)
    for claimed in pending.glob(".*.processing-*"):
        if datetime.fromtimestamp(claimed.stat().st_mtime, timezone.utc) >= stale_claim_cutoff:
            continue
        original_name = claimed.name[1:].split(".processing-", 1)[0]
        original = pending / original_name
        if not original.exists():
            os.replace(claimed, original)
    totals = {"files": 0, "observed": 0, "superseded": 0, "supplied": 0,
              "matched": 0, "written": 0, "failed_files": 0, "failed_observed": 0}
    failures = []
    for path in sorted((*pending.glob("*.json"), *pending.glob("*.json.gz"))):
        observed = []
        claimed = path.with_name(f".{path.name}.processing-{socket.gethostname()}-{os.getpid()}")
        try:
            os.replace(path, claimed)
        except FileNotFoundError:
            continue
        try:
            document = load_document(claimed)
            observed = validate_document(document)
            eligible = current_customer_quotes(sqlite_db, observed, league_ids)
            frozen_matched = 0
            with closing(psycopg2.connect(database_url, connect_timeout=10)) as connection, connection:
                connection.set_session(isolation_level="REPEATABLE READ")
                future, frozen = partition_customer_quotes(connection, eligible)
                result = {"supplied": 0, "matched": 0, "written": 0}
                if future:
                    future_result = record_document(connection, {**document, "quotes": future})
                    if future_result["matched"] != future_result["supplied"]:
                        raise RuntimeError(
                            "future canonical quote verification incomplete: "
                            f"matched {future_result['matched']} of {future_result['supplied']}"
                        )
                    for key in result:
                        result[key] += future_result[key]
                if frozen:
                    frozen_result = record_document(connection, {**document, "quotes": frozen})
                    frozen_matched = frozen_result["matched"]
                    for key in result:
                        result[key] += frozen_result[key]
            os.replace(claimed, processed / path.name)
            totals["files"] += 1
            totals["observed"] += len(observed)
            totals["superseded"] += len(observed) - len(future) - frozen_matched
            for key in ("supplied", "matched", "written"):
                totals[key] += result[key]
        except Exception as exc:
            os.replace(claimed, path)
            totals["failed_files"] += 1
            totals["failed_observed"] += len(observed)
            failures.append(f"{path.name}: {type(exc).__name__}: {exc}")
            continue
    if failures:
        raise RuntimeError(f"quote verification incomplete totals={json.dumps(totals, sort_keys=True)}; failures={' | '.join(failures)}")
    cutoff = utc_now() - timedelta(hours=48)
    for path in (*processed.glob("*.json"), *processed.glob("*.json.gz")):
        if datetime.fromtimestamp(path.stat().st_mtime, timezone.utc) < cutoff:
            path.unlink()
    return totals


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["record"])
    parser.add_argument("--spool-dir", required=True)
    parser.add_argument("--sqlite-db", required=True, type=Path)
    parser.add_argument("--leagues", default="")
    args = parser.parse_args()
    database_url = (
        os.environ.get("ODDS_QUOTE_VERIFICATION_DATABASE_URL")
        or os.environ.get("SUPABASE_DB_URL_SESSION")
        or os.environ.get("SUPABASE_DB_URL")
    )
    if not database_url:
        raise SystemExit("a dedicated quote-verification database URL is required")
    league_ids = [int(value) for value in args.leagues.split(",") if value.strip()]
    print(json.dumps(record_spool(
        Path(args.spool_dir), database_url, args.sqlite_db, league_ids,
    ), sort_keys=True))


if __name__ == "__main__":
    main()
