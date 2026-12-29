#!/usr/bin/env python3
"""Deliver completed SportMonks fixture detail to Supabase.

This is the authoritative post-match delivery worker.  It deliberately works
from explicit fixture IDs, keeps a durable per-fixture ledger in the source
database, retries provider-pending fixtures with backoff, and only publishes a
fixture after the provider payload and the Supabase result have both passed
validation.

The worker is intentionally separate from the large P3 reconciliation.  P3 is
the historical safety net; this bounded queue is the production path for data
that becomes available after a match finishes.
"""

from __future__ import annotations

import argparse
import atexit
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Optional, Sequence

import psycopg2
import requests
from psycopg2.extras import Json
from sqlalchemy import create_engine

from jxd import SportMonksClient, SyncService
from jxd.models import FixturePlayer, FixturePlayerStatistic, FixtureStatistic
from jxd.sync import _extract_stat_value
try:
    from scripts.history_review import keeper_conflict, review
    from scripts.leaderboard_shadow_capture import capture_fixture_id
    from scripts.fixture_source_generation import begin_core_revision, finish_core_revision
except ModuleNotFoundError:  # Direct script execution with repository PYTHONPATH.
    from history_review import keeper_conflict, review
    from leaderboard_shadow_capture import capture_fixture_id
    from fixture_source_generation import begin_core_revision, finish_core_revision


LOG = logging.getLogger("postmatch_fixture_detail_delivery")
UTC = timezone.utc
SOURCE_DB = os.environ.get("JXD_DB_PATH", "data/jxd.sqlite")
FINISHED_STATUSES = {"FT", "AET", "FT_PEN", "FTP", "PEN", "FINISHED", "ENDED"}
# SportMonks' canonical fixture states are preferred by ``_provider_status``.
# Keep the documented short names as compatibility aliases for stored/legacy
# payloads which contain only ``short_name``. These states must not be treated
# as missing post-match detail: they either did not produce a played match or
# need a later provider review (for example POSTPONED -> NS after rescheduling).
NON_COMPETITIVE_STATUSES = {
    "ABAN",
    "ABANDONED",
    "AWAR",
    "AWARDED",
    "CANC",
    "CANCELLED",
    "CANCELED",
    "DEL",
    "DELETED",
    "POST",
    "POSTPONED",
    "WO",
}

# These are the provider-backed metrics consumed by the Team Stats surface.
# They describe metric coverage, not fixture validity. SportMonks legitimately
# omits individual team-stat types by competition, fixture, or zero-event
# representation. A missing type is therefore recorded as NULL/coverage
# evidence and classified as provider-sparse; it must not hold a structurally
# valid completed fixture in an endless pending state.
TRACKED_TEAM_STAT_TYPES = frozenset({42, 45, 56, 57, 78, 83, 84, 85, 86, 100, 109, 581})

# Kept as a compatibility alias for scripts/tests that imported the old name.
# There is no provider type that is universally required for every supported
# competition; structural validity is checked per team below instead.
REQUIRED_TEAM_STAT_TYPES = frozenset()
PROVIDER_SPARSE_TEAM_STAT_TYPES = TRACKED_TEAM_STAT_TYPES
TRACKED_PLAYER_STAT_TYPES = {
    42, 52, 56, 57, 78, 79, 83, 84, 85, 86, 88, 96, 97, 100, 101,
    109, 117, 118, 27267, 580, 9706,
}

# These rows are generated locally from provider-backed facts. They are part
# of the serving read model and must be preserved, but they are not evidence
# that SportMonks returned additional provider detail. Shrink protection must
# compare provider-owned rows only, otherwise every revalidation sees these
# derived rows as a false provider shrink.
DERIVED_STAT_TYPE_IDS = frozenset({200001, 200010, 200011, 200012, 200013})

LEDGER_TABLE = "fixture_detail_deliveries"
ACCEPTED_LOSS_REASON = "provider_pending_shrink"
ACCEPTED_LOSS_WINDOWS = (0, 15, 60, 180)
EXPORT_LOCK_EARLY_RETRY_MARKER = "export_lock_early_retry_used;"
TARGET_STATUS_TABLE = "fixture_detail_delivery_status"
DELIVERY_CONTRACT_VERSION = 2
DELIVERY_REASON_CODES = frozenset(
    {
        "new",
        "running",
        "provider_pending_structure",
        "provider_pending_identity",
        "provider_pending_optional_metrics",
        "provider_pending_shrink",
        "provider_unavailable",
        "accepted",
        "export_failed",
        "dependency_missing",
        "verification_failed",
        "projection_failed",
        "excluded",
        "legacy_unclassified",
        "unknown",
    }
)
LEGACY_PENDING_REASON = (
    "Legacy provider_pending record had no durable classification reason; "
    "provider revalidation required"
)
HANDOFF_REQUEUE_REASON = (
    "Controlled reconciliation worker handoff recovered; provider revalidation required"
)
DEFAULT_HOURS_BACK = 72
DEFAULT_LIMIT = 25
DEFAULT_GRACE_MINUTES = 60
DEFAULT_SOURCE_BUSY_TIMEOUT_MS = 30_000
DEFAULT_RECENT_REVALIDATION_HOURS = 6
# Start well before the 24-hour freshness deadline: sparse payload changes
# require a second independent fetch and the shared worker needs queue headroom.
DEFAULT_DAILY_REVALIDATION_HOURS = 12
DEFAULT_HISTORICAL_REVALIDATION_HOURS = 168
DEFAULT_PROVIDER_UNAVAILABLE_REVIEW_DAYS = 7
DEFAULT_STABLE_CONFIRMATION_MINUTES = 15
TARGET_NEW_FIXTURE_SHARE = 0.8
TARGET_MIN_NEW_FIXTURE_SHARE_DURING_INCIDENT = 0.2


@dataclass(frozen=True)
class ProviderAssessment:
    status: str
    fixture_status: str | None
    finished: bool
    team_stat_types: dict[str, list[int]]
    missing_team_stat_type_ids: dict[str, list[int]]
    player_stat_types: dict[str, list[int]]
    missing_player_stat_type_ids: dict[str, list[int]]
    lineup_counts: dict[str, int]
    player_stat_counts: dict[str, int]
    team_stat_count: int
    player_stat_count: int
    lineup_count: int
    error: str | None = None


@dataclass(frozen=True)
class DetailSnapshot:
    fixture_id: int
    team_stat_count: int
    player_stat_count: int
    lineup_count: int
    team_stat_types: dict[str, list[int]]
    team_stat_values: dict[str, int | float | None]
    player_stat_values: dict[str, int | float | None]
    lineup_values: dict[str, tuple[object, ...]]


class ProviderDetailIncompleteError(RuntimeError):
    """SportMonks returned a finished fixture that cannot be safely published."""


class ProviderFixtureUnavailableError(RuntimeError):
    """SportMonks explicitly returned no fixture for a completed target ID."""


def parse_csv_ints(raw: str | None) -> list[int]:
    values: list[int] = []
    for token in (raw or "").replace("\n", ",").split(","):
        token = token.strip()
        if not token:
            continue
        try:
            value = int(token)
        except ValueError:
            continue
        if value not in values:
            values.append(value)
    return values


def utc_now() -> datetime:
    return datetime.now(UTC)


def iso(value: datetime) -> str:
    return value.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def parse_iso(value: object) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def json_text(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def provider_payload_hash(data: dict[str, Any]) -> str:
    return hashlib.sha256(json_text(data).encode("utf-8")).hexdigest()


def normalized_provider_payload(data: dict[str, Any]) -> dict[str, Any]:
    """Canonicalize provider-owned collections before revision comparison."""
    normalized = dict(data)
    # Period end proves the publication deadline but does not change a ranking
    # fact. Keep the existing bulk revision hash when the normal fetch starts
    # requesting periods; persist the full payload as source evidence.
    normalized.pop("periods", None)
    normalized.pop("events", None)  # tracked separately in the history key
    statistics = [item for item in data.get("statistics") or [] if isinstance(item, dict)]
    normalized["statistics"] = sorted(
        statistics,
        key=lambda item: (
            _int(item.get("participant_id") or item.get("team_id")) or 0,
            _int(item.get("type_id") or ((item.get("type") or {}).get("id") if isinstance(item.get("type"), dict) else None)) or 0,
            str(item.get("location") or ""),
            _int(item.get("id")) or 0,
        ),
    )
    lineups = []
    for lineup in data.get("lineups") or []:
        if not isinstance(lineup, dict):
            continue
        copy = dict(lineup)
        details = [item for item in lineup.get("details") or [] if isinstance(item, dict)]
        copy["details"] = sorted(
            details,
            key=lambda item: (
                _int(item.get("type_id") or ((item.get("type") or {}).get("id") if isinstance(item.get("type"), dict) else None)) or 0,
                _int(item.get("id")) or 0,
            ),
        )
        lineups.append(copy)
    normalized["lineups"] = sorted(
        lineups,
        key=lambda item: (
            _int(item.get("team_id") or item.get("participant_id")) or 0,
            _int(item.get("player_id")) or 0,
            _int(item.get("id")) or 0,
        ),
    )
    return normalized


def normalized_provider_hash(data: dict[str, Any]) -> str:
    return provider_payload_hash(normalized_provider_payload(data))


def revalidation_time(starting_at: object, now: datetime) -> str:
    started = parse_iso(starting_at)
    if started is None:
        return iso(now + timedelta(hours=DEFAULT_HISTORICAL_REVALIDATION_HOURS))
    age = now - started
    if age <= timedelta(hours=72):
        hours = DEFAULT_RECENT_REVALIDATION_HOURS
    elif age <= timedelta(days=30):
        hours = DEFAULT_DAILY_REVALIDATION_HOURS
    else:
        hours = DEFAULT_HISTORICAL_REVALIDATION_HOURS
    return iso(now + timedelta(hours=hours))


def acquire_process_lock() -> int | None:
    """Prevent concurrent workers from writing the shared SQLite spool."""
    # The VPS supervisor acquires the canonical lock around this worker so it
    # can enforce a bounded lease and hand the lock back to settlement before
    # the next tick. The inherited descriptor remains open in this process;
    # do not acquire a second flock on the same path.
    if os.environ.get("STATS_RECONCILE_LOCK_HELD") == "1":
        LOG.info("Using canonical SQLite spool lock held by the VPS supervisor")
        return 0
    # All production writers use the same lock because they share the SQLite
    # spool. Keep an override for isolated/manual runs, but make the
    # production default identical to the VPS wrappers.
    path = os.environ.get("STATS_RECONCILE_LOCK_PATH", "/var/lock/odds-sync.lock")
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    os.ftruncate(fd, 0)
    os.write(fd, f"pid={os.getpid()}\n".encode())
    atexit.register(os.close, fd)
    return fd


def source_connection() -> sqlite3.Connection:
    path = Path(SOURCE_DB)
    if not path.exists():
        raise SystemExit(f"Source database not found: {path}")
    conn = sqlite3.connect(
        str(path),
        timeout=max(float(os.environ.get("JXD_SQLITE_BUSY_TIMEOUT_SECONDS", "30")), 1.0),
    )
    conn.execute(
        "pragma busy_timeout = "
        + str(max(int(os.environ.get("JXD_SQLITE_BUSY_TIMEOUT_MS", str(DEFAULT_SOURCE_BUSY_TIMEOUT_MS))), 1000))
    )
    conn.row_factory = sqlite3.Row
    return conn


def source_engine(source_path: str):
    """Create the ORM connection with the same lock tolerance as the queue connection."""
    timeout_seconds = max(float(os.environ.get("JXD_SQLITE_BUSY_TIMEOUT_SECONDS", "30")), 1.0)
    return create_engine(
        f"sqlite:///{source_path}",
        connect_args={"timeout": timeout_seconds},
        future=True,
    )


def ensure_ledger(conn: sqlite3.Connection) -> None:
    conn.execute(
        f"""
        create table if not exists {LEDGER_TABLE} (
          fixture_id integer primary key,
          league_id integer,
          season_id integer,
          status text not null,
          attempts integer not null default 0,
          first_seen_at text not null,
          last_attempted_at text,
          next_attempt_at text,
          last_successful_at text,
          provider_status text,
          provider_finished integer not null default 0,
          provider_team_stat_count integer not null default 0,
          provider_player_stat_count integer not null default 0,
          provider_lineup_count integer not null default 0,
          provider_team_stat_types text,
          provider_missing_type_ids text,
          provider_player_stat_types text,
          provider_missing_player_type_ids text,
          source_snapshot text,
          target_snapshot text,
          last_error text,
          release_id text,
          updated_at text not null
        )
        """
    )
    conn.execute("""
        create table if not exists fixture_accepted_key_rechecks (
          fixture_id integer primary key,
          accepted_snapshot_id integer not null,
          missing_keys text,
          observations integer not null,
          first_seen_at text not null,
          next_attempt_at text not null
        )
    """)
    existing_columns = {
        row[1]
        for row in conn.execute(f"pragma table_info({LEDGER_TABLE})").fetchall()
    }
    contract_columns_added = False
    for column, ddl in (
        ("provider_player_stat_types", "text"),
        ("provider_missing_player_type_ids", "text"),
        ("last_checked_at", "text"),
        ("next_revalidation_at", "text"),
        ("last_payload_hash", "text"),
        ("last_normalized_hash", "text"),
        ("stable_fetch_count", "integer not null default 0"),
        ("accepted_snapshot_id", "integer"),
        ("delivery_contract_version", "integer not null default 2"),
        ("reason_code", "text not null default 'legacy_unclassified'"),
        ("player_stat_parity", "integer"),
        ("lineup_parity", "integer"),
        ("target_player_stat_count", "integer not null default 0"),
        ("target_lineup_count", "integer not null default 0"),
        ("target_team_stat_count", "integer not null default 0"),
        ("parity_checked_at", "text"),
    ):
        if column not in existing_columns:
            conn.execute(f"alter table {LEDGER_TABLE} add column {column} {ddl}")
            contract_columns_added = True
    if contract_columns_added:
        # SQLite applies an ADD COLUMN default to pre-existing rows.  Those
        # rows have not passed the v2 producer/serving contract yet, so do not
        # let the default version 2 make Operations treat missing parity as a
        # genuine data failure. New rows are promoted to v2 by update_ledger.
        conn.execute(
            f"""
            update {LEDGER_TABLE}
               set delivery_contract_version = 1
             where reason_code = 'legacy_unclassified'
            """
        )
    conn.commit()


def recover_stale_running(
    conn: sqlite3.Connection,
    timeout_minutes: int = 30,
    now: datetime | None = None,
) -> int:
    """Requeue attempts left running after a bounded worker handoff.

    The worker checkpoints each fixture, but a lease timeout can occur between
    the running marker and the final classification. Requeue stale markers
    explicitly so the next attempt is observable and cannot remain an
    unexplained in-flight row indefinitely.
    """
    current = now or utc_now()
    current_text = iso(current)
    cutoff_text = iso(current - timedelta(minutes=max(timeout_minutes, 1)))
    cursor = conn.execute(
        f"""
        update {LEDGER_TABLE}
           set status = 'provider_pending',
               reason_code = 'provider_pending_structure',
               next_attempt_at = ?,
               last_error = 'Previous reconciliation worker exited before final classification; fixture requeued',
               updated_at = ?
         where status = 'running'
           and coalesce(last_attempted_at, updated_at) < ?
        """,
        (current_text, current_text, cutoff_text),
    )
    recovered = int(cursor.rowcount or 0)
    if recovered:
        conn.commit()
    return recovered


def repair_legacy_ledger(
    conn: sqlite3.Connection,
    now: datetime | None = None,
) -> dict[str, list[int]]:
    """Make pre-ledger classifications explicit and safely retryable.

    Older workers could leave provider-pending rows without a reason, and the
    bounded reconciliation handoff used to record controlled interruptions as
    ``failed``.  Neither state describes a provider failure.  Repair them at
    worker startup so the queue is self-healing, auditable, and cannot expose
    an opaque pending row indefinitely.  No provider or serving data is
    accepted by this migration; every repaired fixture still goes through the
    normal fetch, snapshot, comparison, and activation gates.
    """
    current_text = iso(now or utc_now())
    legacy_rows = [
        int(row[0])
        for row in conn.execute(
            f"""
            select fixture_id
              from {LEDGER_TABLE}
             where status = 'provider_pending'
               and (last_error is null or trim(last_error) = '')
            """
        ).fetchall()
    ]
    handoff_rows = [
        int(row[0])
        for row in conn.execute(
            f"""
            select fixture_id
              from {LEDGER_TABLE}
             where status = 'failed'
               and last_error = 'Controlled reconciliation worker handoff; fixture requeued'
            """
        ).fetchall()
    ]
    if legacy_rows:
        conn.execute(
            f"""
            update {LEDGER_TABLE}
               set last_error = ?,
                   reason_code = 'legacy_unclassified',
                   next_attempt_at = ?,
                   release_id = ?,
                   updated_at = ?
             where status = 'provider_pending'
               and (last_error is null or trim(last_error) = '')
            """,
            (LEGACY_PENDING_REASON, current_text, release_id(), current_text),
        )
    if handoff_rows:
        conn.execute(
            f"""
            update {LEDGER_TABLE}
               set status = 'provider_pending',
                   reason_code = 'legacy_unclassified',
                   next_attempt_at = ?,
                   last_error = ?,
                   release_id = ?,
                   updated_at = ?
             where status = 'failed'
               and last_error = 'Controlled reconciliation worker handoff; fixture requeued'
            """,
            (current_text, HANDOFF_REQUEUE_REASON, release_id(), current_text),
        )
    if legacy_rows or handoff_rows:
        conn.commit()
    return {"legacy_pending": legacy_rows, "handoff_failed": handoff_rows}


def release_id() -> str:
    explicit = os.environ.get("RUNTIME_RELEASE_ID") or os.environ.get("PIPELINE_RELEASE_ID")
    if explicit:
        return explicit
    manifest = Path(__file__).with_name("vps") / "runtime_manifest.sha1"
    if manifest.exists():
        return hashlib.sha1(manifest.read_bytes()).hexdigest()[:12]
    return "local"


def due(value: object, now: datetime) -> bool:
    parsed = parse_iso(value)
    return parsed is None or parsed <= now


def stable_confirmation_due(
    status: str,
    reason_code: str | None,
    stable_fetch_count: int,
    last_attempted_at: object,
    now: datetime,
) -> bool:
    """Return whether a first sparse/shrink revision needs its safety fetch.

    General delivery failures use exponential backoff. A structurally usable
    provider response awaiting one identical confirmation is different: long
    backoff only delays a safety verdict and can keep an otherwise valid
    fixture pending for a day. Keep that second observation bounded without
    weakening the requirement for two identical normalized payloads.
    """
    if status != "provider_pending" or stable_fetch_count != 1:
        return False
    if reason_code not in {
        "provider_pending_optional_metrics",
        "provider_pending_identity",
        "provider_pending_shrink",
    }:
        return False
    attempted = parse_iso(last_attempted_at)
    return attempted is not None and now - attempted >= timedelta(
        minutes=DEFAULT_STABLE_CONFIRMATION_MINUTES
    )


def candidate_fixture_ids(
    conn: sqlite3.Connection,
    league_ids: Sequence[int],
    hours_back: int,
    limit: int,
    force: bool = False,
) -> list[int]:
    now = utc_now()
    cutoff = now - timedelta(hours=max(hours_back, 0))
    params: list[object] = [cutoff.strftime("%Y-%m-%d %H:%M:%S"), now.strftime("%Y-%m-%d %H:%M:%S")]
    league_clause = ""
    if league_ids:
        placeholders = ",".join("?" for _ in league_ids)
        league_clause = f"and f.league_id in ({placeholders})"
        params.extend(league_ids)
    rows = conn.execute(
        f"""
        select f.id, f.starting_at, d.status, d.next_attempt_at, d.updated_at,
               d.next_revalidation_at, d.reason_code, d.stable_fetch_count,
               d.last_attempted_at, f.status, f.status_code, d.provider_status
          from fixtures f
          left join {LEDGER_TABLE} d on d.fixture_id = f.id
         where ((f.starting_at >= ? and f.starting_at <= ?)
            or d.next_revalidation_at is not null
            or d.next_attempt_at is not null)
           {league_clause}
         order by
           case when f.starting_at >= ? then 0 else 1 end,
           f.starting_at asc,
           f.id asc
        """,
        [*params, cutoff.strftime("%Y-%m-%d %H:%M:%S")],
    ).fetchall()
    selected: list[int] = []
    now = utc_now()
    for row in rows:
        status = str(row[2] or "new")
        fixture_states = {str(value).upper() for value in row[9:11] if value}
        if fixture_states & {"POST", "POSTP", "POSTPONED"}:
            continue
        rediscovered_final = (
            status == "excluded"
            and str(row[11] or "").upper() in {"POST", "POSTP", "POSTPONED"}
            and bool(fixture_states)
            and fixture_states <= FINISHED_STATUSES
        )
        if not force and status == "running":
            running_at = parse_iso(row[4])
            if running_at and now - running_at < timedelta(minutes=30):
                continue
        if not force:
            if status == "verified":
                # Verified is deliberately non-terminal. Existing rows from
                # before revalidation was introduced have no schedule and
                # are rechecked while they remain in the recent window.
                revalidation_at = row[5]
                if revalidation_at is not None and not due(revalidation_at, now):
                    continue
                if revalidation_at is None and parse_iso(row[1]) and parse_iso(row[1]) < now - timedelta(hours=max(hours_back, 0)):
                    continue
            elif status == "provider_sparse" and not due(row[3], now):
                continue
            elif not rediscovered_final and row[3] is not None and not due(row[3], now) and not stable_confirmation_due(
                status,
                str(row[6]) if row[6] is not None else None,
                int(row[7] or 0),
                row[8] or row[4],
                now,
            ):
                continue
        selected.append(int(row[0]))
        if len(selected) >= max(limit, 0):
            break
    return selected


def rediscovered_postponement_sql() -> str:
    """Discovery permits a detail fetch, never quarantine release or publication."""
    return """(x.exclusion_type = 'provider_unavailable'
        and upper(coalesce(x.evidence->>'provider_status', '')) in ('POST', 'POSTP', 'POSTPONED')
        and upper(coalesce(f.status, f.status_code, '')) in ('FT','AET','FT_PEN','FTP','PEN','FINISHED','ENDED')
        and (f.status is null or upper(f.status) in ('FT','AET','FT_PEN','FTP','PEN','FINISHED','ENDED'))
        and (f.status_code is null or upper(f.status_code) in ('FT','AET','FT_PEN','FTP','PEN','FINISHED','ENDED')))"""


def candidate_target_fixture_ids(
    target_url: str,
    league_ids: Sequence[int],
    limit: int,
    force: bool = False,
    season_ids: Sequence[int] | None = None,
    short_window_due_only: bool = False,
) -> list[int]:
    """Select completed target fixtures missing or due for provider detail.

    Historical backfills must make progress even when a large retry queue is
    eligible. Reserve most of every batch for fixtures with no delivery row,
    while retaining a bounded retry/revalidation lane. If either lane is
    smaller than its reservation, the spare slots are filled from the other
    lane. This prevents repeated shrink confirmations from starving the
    never-delivered population.
    """
    clauses = [
        f"((f.home_score is not null and f.away_score is not null) or exists (select 1 from public.fixture_stats_quality_exclusions x where x.fixture_id = f.id and {rediscovered_postponement_sql()}))",
        "upper(coalesce(f.status, '')) not in ('POST','POSTP','POSTPONED')",
        "upper(coalesce(f.status_code, '')) not in ('POST','POSTP','POSTPONED')",
        f"not exists (select 1 from public.fixture_stats_quality_exclusions x where x.fixture_id = f.id and (x.exclusion_type = 'duplicate' or x.next_review_at is null or x.next_review_at > now()) and not {rediscovered_postponement_sql()})",
    ]
    params: list[object] = []
    if league_ids:
        clauses.append("f.league_id = any(%s)")
        params.append(list(league_ids))
    if season_ids:
        clauses.append("f.season_id = any(%s)")
        params.append(list(season_ids))
    if not force and not short_window_due_only:
        # A retained acceptance keeps its serving status. All ordinary queue
        # lanes must honor its explicit due time, including overdue revalidation.
        clauses.append(f"""not (
            d.reason_code is not distinct from '{ACCEPTED_LOSS_REASON}'
            and d.accepted_snapshot_id is not null
            and coalesce(d.next_attempt_at > now(), false)
        )""")
    requested = max(int(limit), 0)
    if requested == 0:
        return []

    # Discovery can prove an old postponement is now FT without granting
    # score or detail acceptance. Let its first valid detail read use the
    # normal bounded live queue instead of competing with historical retries.
    reopened = f"""(d.status = 'excluded' and exists (
        select 1 from public.fixture_stats_quality_exclusions x
         where x.fixture_id = f.id and {rediscovered_postponement_sql()}
    ))"""

    def fetch_candidates(
        target_conn: Any,
        extra_clause: str,
        order_clause: str,
        include_recency: bool = False,
    ) -> list[int] | list[tuple[int, bool]]:
        columns = (
            "f.id, f.starting_at >= date_trunc('day', now()) - interval '30 days'"
            if include_recency else "f.id"
        )
        query = f"""
            select {columns}
              from public.fixtures f
              left join public.fixture_detail_delivery_status d on d.fixture_id = f.id
             where {' and '.join([*clauses, extra_clause])}
             order by {order_clause}
             limit %s
        """
        with target_conn.cursor() as cur:
            cur.execute(query, [*params, requested])
            if include_recency:
                return [(int(row[0]), bool(row[1])) for row in cur.fetchall()]
            return [int(row[0]) for row in cur.fetchall()]

    with psycopg2.connect(target_url, connect_timeout=20) as target_conn:
        if short_window_due_only:
            if force:
                raise ValueError("short-window reconciliation cannot force fixture reads")
            # The short lease is for newly finished fixtures and due first
            # confirmations only. A first-delivery attempt interrupted after
            # its running status was published can re-enter after two minutes;
            # the shared process and writer locks exclude a concurrent writer.
            # Do not spend it on historical backfill, failures, shrink
            # rechecks, or accepted revalidation. Requiring
            # both the scheduled due time and fifteen elapsed minutes prevents
            # an older target schedule from bypassing a changed-payload wait.
            # Once a retained provider snapshot proves the finish time, serve
            # due confirmations in deadline order from 45 minutes onward.
            # This gives the bounded source and publisher several normal
            # windows before the 90-minute customer deadline, while preserving
            # the provider stability and canonical lease requirements.
            query = f"""
                select f.id
                  from public.fixtures f
                  left join public.fixture_detail_delivery_status d on d.fixture_id = f.id
                  left join lateral (
                    select leaderboard_shadow_v1.fixture_verified_finished_at_v1(
                             s.payload,
                             coalesce(nullif(btrim(f.status_code),''),f.status,''),
                             f.starting_at,s.fetched_at
                           ) as finished_at
                      from public.fixture_detail_snapshots s
                     where s.fixture_id=f.id
                       and d.provider_finished is true
                       and d.accepted_snapshot_id is null
                     order by s.fetched_at desc limit 1
                  ) finish on true
                 where {' and '.join(clauses)}
                   and f.starting_at >= now() - interval '8 hours'
                   and f.starting_at <= now()
                   and upper(coalesce(nullif(btrim(f.status_code),''),f.status,''))
                       in ('FT','AET','FT_PEN','FT-PEN','FTP','AFTER_PENALTIES','FINISHED','ENDED')
                   and (
                     d.fixture_id is null
                     or {reopened}
                     or (
                       d.status = 'provider_pending'
                       and d.accepted_snapshot_id is null
                       and d.reason_code in (
                         'provider_pending_optional_metrics',
                         'provider_pending_identity'
                       )
                       and d.stable_fetch_count = 1
                       and d.next_attempt_at <= now()
                       and coalesce(d.last_attempted_at,d.updated_at)
                           <= now() - interval '15 minutes'
                     )
                     or (
                       d.status = 'export_failed'
                       and f.league_id in (8,9,82,301,384,564)
                       and d.accepted_snapshot_id is null
                       and d.provider_finished is true
                       and d.stable_fetch_count >= 2
                       and left(d.last_error, length('{EXPORT_LOCK_EARLY_RETRY_MARKER}'))
                           = '{EXPORT_LOCK_EARLY_RETRY_MARKER}'
                       and d.next_attempt_at <= now()
                       and d.next_attempt_at <= d.last_attempted_at + interval '20 minutes'
                       and coalesce(d.last_attempted_at,d.updated_at)
                           <= now() - interval '15 minutes'
                       and finish.finished_at is not null
                     )
                     or (
                       d.status = 'running'
                       and d.accepted_snapshot_id is null
                       and coalesce(d.last_attempted_at,d.updated_at)
                           <= now() - interval '2 minutes'
                     )
                   )
                 order by case
                            when finish.finished_at <= now() - interval '45 minutes' then 0
                            when d.fixture_id is null then 1
                            when {reopened} then 1
                            else 2
                          end,
                          finish.finished_at,
                          coalesce(d.next_attempt_at, f.starting_at), f.id
                 limit %s
            """
            with target_conn.cursor() as cur:
                cur.execute(query, [*params, min(requested, 2)])
                return [int(row[0]) for row in cur.fetchall()]
        if force:
            return fetch_candidates(
                target_conn,
                "true",
                "f.starting_at desc, f.id desc",
            )

        # A finished match must get its first detail read and any stable
        # provider-sparse confirmation before old backfill/revalidation cohorts
        # consume every two-cohort source batch. Select one due row per recent
        # league-season, except a second due confirmation in a cohort with a
        # verified finish at least 45 minutes ago. Earliest verified finish
        # leads the bounded queue, so one league's live deadlines are not
        # displaced by older due timestamps in unrelated cohorts.
        # Every fifth quarter-hour window remains available to the ordinary
        # new/retry lanes even during a sustained live slate.
        # A target fixture can become FT while its last detail read was still
        # in play. That pending read may have a 60/180-minute retry backoff,
        # hiding the first finished detail until after the launch deadline.
        # Reuse the existing bounded live batch for one early probe of each
        # trusted core finish revision. The core evidence timestamp advances
        # only when status or score changes. Once this worker records its
        # attempt, an unfinished provider reply follows the normal backoff.
        # A provider that remains in play stays pending; quality confirmation
        # and the normal backoff are not bypassed by an acceptance shortcut.
        finish_probe = """
          f.league_id in (8,9,82,301,384,564)
          and f.starting_at >= now() - interval '4 hours'
          and d.provider_finished is not true
          and d.accepted_snapshot_id is null
          and d.last_attempted_at <= now() - interval '30 minutes'
          and f.detail_finish_evidence_at > d.last_attempted_at
          and upper(coalesce(nullif(btrim(f.status), ''), 'FT'))
              in ('FT','AET','FT_PEN','FT-PEN','FTP','AFTER_PENALTIES','FINISHED','ENDED')
          and upper(coalesce(nullif(btrim(f.status_code), ''), 'FT'))
              in ('FT','AET','FT_PEN','FT-PEN','FTP','AFTER_PENALTIES','FINISHED','ENDED')
          and d.next_attempt_at > now()
        """
        live_due = f"""
          case when {finish_probe}
            then d.last_attempted_at + interval '30 minutes'
            else coalesce(d.next_attempt_at, f.starting_at)
          end
        """
        live_query = f"""
            select live.id,live.deadline_priority,live.league_id,live.season_id
              from (
                select f.id, f.league_id, f.season_id,
                       {live_due} as due_at,
                       finish.finished_at,
                       f.detail_finish_evidence_at,
                       case
                         when f.league_id in (8,9,82,301,384,564)
                          and coalesce(finish.finished_at, f.detail_finish_evidence_at)
                              <= now() - interval '45 minutes' then 0
                         when f.league_id in (8,9,82,301,384,564) then 1
                         when coalesce(finish.finished_at, f.detail_finish_evidence_at)
                              <= now() - interval '45 minutes' then 2
                         else 3
                       end as deadline_priority,
                       row_number() over (
                         partition by f.league_id, f.season_id
                                  order by case
                                    when coalesce(finish.finished_at, f.detail_finish_evidence_at)
                                         <= now() - interval '45 minutes' then 0
                                    else 1
                                  end,
                                  coalesce(finish.finished_at, f.detail_finish_evidence_at, f.starting_at),
                                  {live_due}, f.id
                       ) as cohort_rank
                  from public.fixtures f
                  left join public.fixture_detail_delivery_status d on d.fixture_id=f.id
                  left join lateral (
                    select leaderboard_shadow_v1.fixture_verified_finished_at_v1(
                             s.payload,
                             coalesce(nullif(btrim(f.status_code),''),f.status,''),
                             f.starting_at,s.fetched_at
                           ) as finished_at
                      from public.fixture_detail_snapshots s
                     where s.fixture_id=f.id
                       and d.provider_finished is true
                       and d.accepted_snapshot_id is null
                     order by s.fetched_at desc limit 1
                  ) finish on true
                 where {' and '.join(clauses)}
                   and f.starting_at >= now() - interval '8 hours'
                   and upper(coalesce(nullif(btrim(f.status_code),''),f.status,''))
                       in ('FT','AET','FT_PEN','FT-PEN','FTP','AFTER_PENALTIES','FINISHED','ENDED')
                   and (
                     d.status is null
                     or {reopened}
                     or (
                       d.status = 'export_failed'
                       and f.league_id in (8,9,82,301,384,564)
                       and d.accepted_snapshot_id is null
                       and d.provider_finished is true
                       and d.stable_fetch_count >= 2
                       and left(d.last_error, length('{EXPORT_LOCK_EARLY_RETRY_MARKER}'))
                           = '{EXPORT_LOCK_EARLY_RETRY_MARKER}'
                       and d.next_attempt_at <= now()
                       and d.next_attempt_at <= d.last_attempted_at + interval '20 minutes'
                       and finish.finished_at is not null
                     )
                     or (d.status = 'provider_pending' and (
                       d.next_attempt_at is null
                       or d.next_attempt_at <= now()
                       or ({finish_probe})
                       or (d.reason_code in (
                         'provider_pending_optional_metrics',
                         'provider_pending_identity',
                         'provider_pending_shrink'
                       ) and d.stable_fetch_count = 1
                          and coalesce(d.last_attempted_at,d.updated_at)
                              <= now() - interval '15 minutes')
                     ))
                   )
              ) live
             where live.cohort_rank=1
                or (live.deadline_priority=0 and live.cohort_rank=2)
             order by live.deadline_priority,
                      coalesce(live.finished_at, live.detail_finish_evidence_at, live.due_at),
                      live.due_at, live.league_id, live.season_id, live.id
             limit %s
        """
        with target_conn.cursor() as cur:
            cur.execute(live_query, [*params, requested])
            live_candidates = [
                (int(row[0]), int(row[1]), int(row[2]), int(row[3]))
                for row in cur.fetchall()
            ]

        new_candidates = fetch_candidates(
            target_conn,
            "d.fixture_id is null",
            # Keep one bounded batch within a small number of league-season
            # cohorts. Projection refresh is keyed by this pair; clustering
            # the queue avoids rebuilding 15-20 unrelated read models for a
            # 50-fixture batch while the fair lane still advances every
            # supported competition over time.
            "f.season_id desc, f.league_id, f.starting_at asc, f.id asc",
        )
        recovery_candidates = fetch_candidates(
            target_conn,
            """
            d.fixture_id is not null
            and (
              (
                d.status in ('failed', 'export_failed', 'verification_failed', 'projection_failed')
                and (d.next_attempt_at is null or d.next_attempt_at <= now())
              )
              or (
                d.status = 'running'
                and coalesce(d.last_attempted_at, d.updated_at) < now() - interval '30 minutes'
              )
              or (
                d.status = 'excluded'
                and d.next_attempt_at is not null
                and (d.next_attempt_at <= now() or exists (
                  select 1 from public.fixture_stats_quality_exclusions x
                  where x.fixture_id = f.id and REDISCOVERED_POSTPONEMENT
                ))
              )
            )
            """.replace("REDISCOVERED_POSTPONEMENT", rediscovered_postponement_sql()),
            """
            coalesce(d.next_attempt_at, d.updated_at, f.starting_at),
            f.season_id desc,
            f.league_id,
            f.starting_at asc,
            f.id asc
            """,
        )
        pending_rows = fetch_candidates(
            target_conn,
            """
            d.fixture_id is not null
            and d.status = 'provider_pending'
            and (
              d.next_attempt_at is null
              or d.next_attempt_at <= now()
              or (
                d.reason_code in (
                  'provider_pending_optional_metrics',
                  'provider_pending_identity',
                  'provider_pending_shrink'
                )
                and d.stable_fetch_count = 1
                and coalesce(d.last_attempted_at, d.updated_at)
                    <= now() - interval '15 minutes'
              )
            )
            """,
            """
            case
              -- Customer-visible recent fixtures have a 24-hour delivery
              -- SLA in Operations.  Put breached and approaching-SLA work
              -- ahead of historical backfill, while the surrounding retry
              -- lane still reserves capacity for recovery and revalidation.
              when f.starting_at >= date_trunc('day', now()) - interval '30 days'
               and d.first_seen_at <= now() - interval '24 hours'
              then 0
              when f.starting_at >= date_trunc('day', now()) - interval '30 days'
               and d.first_seen_at <= now() - interval '12 hours'
              then 1
              when f.starting_at >= date_trunc('day', now()) - interval '30 days'
              then 2
              else 3
            end,
            case
              when d.last_error like 'Legacy provider_pending record%%'
              then 0
              when nullif(btrim(d.last_error), '') is null
              then 0
              else 1
            end,
            -- Oldest due confirmation wins before season numbering. The
            -- downstream cohort cap still bounds projection work, but a newer
            -- season must not repeatedly displace an older overdue retry.
            coalesce(d.next_attempt_at, d.updated_at, f.starting_at),
            f.season_id desc,
            f.league_id,
            f.starting_at desc,
            f.id asc
            """,
            include_recency=True,
        )
        pending_candidates = [fixture_id for fixture_id, _recent in pending_rows]
        urgent_pending_candidates = fetch_candidates(
            target_conn,
            """
            d.fixture_id is not null
            and d.status = 'provider_pending'
            and f.starting_at >= date_trunc('day', now()) - interval '30 days'
            and d.first_seen_at <= now() - interval '24 hours'
            and (
              d.next_attempt_at is null
              or d.next_attempt_at <= now()
              or (
                d.reason_code in (
                  'provider_pending_optional_metrics',
                  'provider_pending_identity',
                  'provider_pending_shrink'
                )
                and d.stable_fetch_count = 1
                and coalesce(d.last_attempted_at, d.updated_at)
                    <= now() - interval '15 minutes'
              )
            )
            """,
            """
            coalesce(d.next_attempt_at, d.updated_at, f.starting_at),
            f.season_id desc,
            f.league_id,
            f.starting_at desc,
            f.id asc
            """,
        )
        # Do not depend on comparison tables to run urgent delivery. Leave
        # broken imports, protected reviews and pending retries in this queue.
        separate_history = ""
        if os.environ.get("STATS_HISTORY_ROTATION") == "1" and not (force or season_ids):
            separate_history = """
              and not coalesce((
                f.starting_at < date_trunc('day',now())-interval '30 days'
                and d.reason_code='accepted' and d.provider_finished
                and d.accepted_snapshot_id is not null and d.next_revalidation_at is not null
                and d.next_attempt_at is null and d.delivery_contract_version>=2
                and d.player_stat_parity and d.lineup_parity
                and d.target_player_stat_count>0 and d.target_lineup_count>0
                and not exists(select from operations.player_history_review h where h.fixture_id=f.id)
                and not exists(select from public.fixture_stats_quality_exclusions x where x.fixture_id=f.id)
              ),false)
            """
        revalidation_candidates = fetch_candidates(
            target_conn,
            """
            d.fixture_id is not null
            and d.status in ('verified', 'provider_sparse')
            and (
              (d.reason_code = 'provider_pending_shrink'
               and d.accepted_snapshot_id is not null and d.next_attempt_at <= now())
              or (d.next_revalidation_at is not null and d.next_revalidation_at <= now())
              or (
                f.starting_at >= date_trunc('day', now()) - interval '30 days'
                and d.last_successful_at <= now() - interval '12 hours'
              )
              or (d.status = 'verified' and d.next_revalidation_at is null)
              or coalesce(d.delivery_contract_version, 1) < 2
              or d.accepted_snapshot_id is null
              or d.player_stat_parity is distinct from true
              or d.lineup_parity is distinct from true
              or coalesce(d.target_player_stat_count, 0) <= 0
              or coalesce(d.target_lineup_count, 0) <= 0
            )
            """ + separate_history,
            """
            case when f.starting_at >= date_trunc('day', now()) - interval '30 days'
              then 0 else 1 end,
            case when f.id in (select fixture_id from operations.player_history_review)
              then 0 else 1 end,
            case when d.accepted_snapshot_id is null then 0 else 1 end,
            coalesce(d.last_successful_at, d.updated_at, f.starting_at),
            f.season_id desc,
            f.league_id,
            f.starting_at asc,
            f.id asc
            """,
        )

        # Count recent rechecks separately so historical backfill cannot consume
        # the capacity needed to confirm data before its freshness deadline.
        # The age clause also advances schedules written by the old 24h policy
        # without rewriting ledger timestamps or accepted evidence.
        urgent_revalidation_candidates = fetch_candidates(
            target_conn,
            """
            d.status in ('verified', 'provider_sparse')
            and f.starting_at >= date_trunc('day', now()) - interval '30 days'
            and (d.last_successful_at is null
                 or d.last_successful_at <= now() - interval '12 hours')
            """,
            "coalesce(d.last_successful_at, d.updated_at, f.starting_at), f.id",
        )

    # A customer-visible SLA incident is not ordinary backlog. Temporarily
    # expand the retry lane enough to drain every eligible breach in the
    # candidate pool, while retaining a minimum historical lane and one slot
    # each for hard-failure recovery and revalidation.
    urgent_pending_count = len(urgent_pending_candidates)
    new_quota, retry_quota = target_candidate_quotas(
        requested,
        urgent_retry_count=urgent_pending_count + len(urgent_revalidation_candidates),
    )
    recovery_quota, pending_quota, revalidation_quota = target_retry_lane_quotas(
        retry_quota,
        urgent_pending_count=urgent_pending_count,
        urgent_revalidation_count=len(urgent_revalidation_candidates),
    )
    # The historical worker can retain two projection cohorts per batch. A
    # steady recovery/revalidation cohort and a new-fixture cohort can otherwise
    # exclude every due pending cohort indefinitely. Alternate the first retry
    # cohort across safe live-tick windows. A breached pending SLA takes the
    # first retry slot in every window. The first new fixture still enters
    # immediately after it, and no batch or cohort limit changes.
    live_tick_seconds = max(1, int(os.environ.get("STATS_RECONCILE_LIVE_TICK_SECONDS", "900")))
    pending_first = (
        bool(pending_rows and pending_rows[0][1])
        and (urgent_pending_count > 0 or int(utc_now().timestamp()) // live_tick_seconds % 2 == 0)
    )
    retry_candidates = interleave_retry_lanes(
        recovery_candidates[:recovery_quota],
        pending_candidates[:pending_quota],
        revalidation_candidates[:revalidation_quota],
        pending_first=pending_first,
    )
    allocated_ids = set(retry_candidates)
    retry_candidates.extend(
        fixture_id
        for fixture_id in interleave_retry_lanes(
            recovery_candidates[recovery_quota:],
            pending_candidates[pending_quota:],
            revalidation_candidates[revalidation_quota:],
            pending_first=pending_first,
        )
        if fixture_id not in allocated_ids
    )

    selected = interleave_candidate_lanes(
        new_candidates[:new_quota],
        retry_candidates[:retry_quota],
    )
    if len(selected) < requested:
        selected.extend(new_candidates[new_quota : new_quota + requested - len(selected)])
    if len(selected) < requested:
        selected.extend(retry_candidates[retry_quota : retry_quota + requested - len(selected)])
    if live_candidates:
        # The fifth window reserves ordinary progress only when no verified
        # finish is already close to its deadline. Urgent source confirmations
        # retain their bounded two-fixture prefix in every window.
        live_pool = (
            [row for row in live_candidates if row[1] in (0, 2)]
            if int(utc_now().timestamp()) // 900 % 5 == 4
            else live_candidates
        )
        # The downstream projection cap is two cohorts. Fill those places
        # from distinct due cohorts before allowing a second fixture from one
        # cohort; otherwise a duplicate can hide another launch deadline.
        priority = []
        for tier in (
            [row for row in live_pool if row[1] in (0, 1)],
            [row for row in live_pool if row[1] in (2, 3)],
        ):
            seen_cohorts = {(row[2], row[3]) for row in live_pool if row[0] in priority}
            for row in tier:
                cohort = (row[2], row[3])
                if cohort not in seen_cohorts:
                    priority.append(row[0])
                    seen_cohorts.add(cohort)
                if len(priority) == 2:
                    break
            if len(priority) < 2:
                priority.extend(row[0] for row in tier if row[0] not in priority)
                priority = priority[:2]
            if len(priority) == 2:
                break
        priority_set = set(priority)
        selected = priority + [fixture_id for fixture_id in selected if fixture_id not in priority_set]
    return selected[:requested]


def target_candidate_quotas(
    limit: int,
    new_share: float = TARGET_NEW_FIXTURE_SHARE,
    urgent_retry_count: int = 0,
) -> tuple[int, int]:
    """Return the reserved new-fixture and retry slots for one target batch."""
    requested = max(int(limit), 0)
    if requested == 0:
        return 0, 0
    default_new = min(requested, max(1, math.ceil(requested * new_share)))
    minimum_new = min(
        requested,
        max(1, math.ceil(requested * TARGET_MIN_NEW_FIXTURE_SHARE_DURING_INCIDENT)),
    )
    urgent_retry = min(max(int(urgent_retry_count), 0), requested - minimum_new)
    new_quota = min(default_new, requested - urgent_retry)
    return new_quota, requested - new_quota


def target_retry_lane_quotas(
    limit: int,
    urgent_pending_count: int = 0,
    urgent_revalidation_count: int = 0,
) -> tuple[int, int, int]:
    """Reserve progress for hard failures, provider waits, and revalidation."""

    requested = max(int(limit), 0)
    if requested == 0:
        return 0, 0, 0
    if requested == 1:
        return 1, 0, 0
    if requested == 2:
        return 1, 1, 0
    if urgent_pending_count > 0:
        # Finish overdue confirmations before opening more revalidation work.
        # Demand-proportional shares let a large accepted backlog continually
        # create new pending rows faster than their second fetches could clear.
        return 1, requested - 2, 1
    if urgent_revalidation_count > 0:
        return 1, 1, requested - 2
    recovery = max(1, round(requested * 0.3))
    revalidation = max(1, round(requested * 0.3))
    pending = requested - recovery - revalidation
    if pending < 1:
        pending = 1
        revalidation = requested - recovery - pending
    return recovery, pending, revalidation


def interleave_retry_lanes(
    recovery_candidates: Sequence[int],
    pending_candidates: Sequence[int],
    revalidation_candidates: Sequence[int],
    pending_first: bool = False,
) -> list[int]:
    """Round-robin retry categories so a later cohort cap preserves each one."""

    lanes = (
        [list(pending_candidates), list(recovery_candidates), list(revalidation_candidates)]
        if pending_first else
        [list(recovery_candidates), list(pending_candidates), list(revalidation_candidates)]
    )
    combined: list[int] = []
    index = 0
    while any(index < len(lane) for lane in lanes):
        for lane in lanes:
            if index < len(lane):
                combined.append(lane[index])
        index += 1
    return combined


def interleave_candidate_lanes(
    new_candidates: Sequence[int],
    retry_candidates: Sequence[int],
) -> list[int]:
    """Preserve both queue lanes when a later projection-cohort cap applies.

    Retries used to be appended after every new fixture. The cohort limiter
    could truncate the batch before reaching the first retry, indefinitely
    leaving recoverable `export_failed` rows red. Start each weighted group
    with one retry, followed by the proportional number of new fixtures.
    """

    pending_new = list(new_candidates)
    pending_retry = list(retry_candidates)
    if not pending_retry:
        return pending_new
    if not pending_new:
        return pending_retry

    new_per_retry = max(1, math.ceil(len(pending_new) / len(pending_retry)))
    combined: list[int] = []
    new_index = 0
    for retry_id in pending_retry:
        combined.append(retry_id)
        combined.extend(pending_new[new_index : new_index + new_per_retry])
        new_index += new_per_retry
    combined.extend(pending_new[new_index:])
    return combined


def excluded_target_fixture_ids(target_url: str, fixture_ids: Sequence[int]) -> set[int]:
    """Return quality-excluded IDs so source and target queues share one gate."""
    ids = [int(value) for value in fixture_ids]
    if not ids:
        return set()
    with psycopg2.connect(target_url, connect_timeout=20) as target_conn:
        with target_conn.cursor() as cur:
            cur.execute(
                f"select x.fixture_id from public.fixture_stats_quality_exclusions x join public.fixtures f on f.id = x.fixture_id where x.fixture_id = any(%s) and (x.exclusion_type = 'duplicate' or x.next_review_at is null or x.next_review_at > now()) and not {rediscovered_postponement_sql()}",
                (ids,),
            )
            return {int(row[0]) for row in cur.fetchall()}


def target_fixture_metadata(
    target_url: str,
    fixture_ids: Sequence[int],
) -> dict[
    int,
    tuple[int | None, int | None, str | None, int, int, int, str | None, str | None],
]:
    """Load serving identity metadata for target-queue fixtures.

    Historical target rows can be absent from the SQLite spool. Keeping their
    league/season identity in the source ledger is required for scoped API
    coverage and for resumable backfill selection.
    """
    ids = [int(value) for value in fixture_ids]
    if not ids:
        return {}
    with psycopg2.connect(target_url, connect_timeout=20) as target_conn:
        with target_conn.cursor() as cur:
            cur.execute(
                """
                select f.id, f.league_id, f.season_id, f.starting_at,
                       (select count(distinct (fs.team_id, fs.type_id))
                          from public.fixture_statistics fs
                         where fs.fixture_id = f.id
                           and fs.type_id <> all(%s)) as team_stat_count,
                       (select count(distinct (fps.player_id, fps.team_id, fps.type_id))
                          from public.fixture_player_statistics fps
                         where fps.fixture_id = f.id
                           and fps.type_id <> all(%s)) as player_stat_count,
                       coalesce(d.attempts, 0),
                       d.first_seen_at,
                       d.last_attempted_at
                  from public.fixtures f
                  left join public.fixture_detail_delivery_status d on d.fixture_id = f.id
                 where f.id = any(%s)
                """,
                (list(DERIVED_STAT_TYPE_IDS), list(DERIVED_STAT_TYPE_IDS), ids),
            )
            return {
                int(row[0]): (
                    _int(row[1]),
                    _int(row[2]),
                    str(row[3]) if row[3] is not None else None,
                    int(row[4] or 0),
                    int(row[5] or 0),
                    int(row[6] or 0),
                    str(row[7]) if row[7] is not None else None,
                    str(row[8]) if row[8] is not None else None,
                )
                for row in cur.fetchall()
            }


def hydrate_missing_source_delivery_history(
    conn: sqlite3.Connection,
    fixture_id: int,
    target_meta: tuple[
        int | None,
        int | None,
        str | None,
        int,
        int,
        int,
        str | None,
        str | None,
    ],
    now: datetime | None = None,
) -> bool:
    """Restore target retry history after a local spool loss or rollback.

    The serving projection can outlive the SQLite spool. Recreating a missing
    source row with a new first-seen timestamp would hide an existing SLA
    breach and reset backoff. Preserve only durable timing/attempt metadata;
    provider payload evidence is re-fetched and revalidated normally.
    """
    existing = conn.execute(
        f"select 1 from {LEDGER_TABLE} where fixture_id = ?",
        (fixture_id,),
    ).fetchone()
    first_seen_at = target_meta[6]
    if existing is not None or first_seen_at is None:
        return False
    current_text = iso(now or utc_now())
    conn.execute(
        f"""
        insert into {LEDGER_TABLE} (
          fixture_id, league_id, season_id, status, attempts, first_seen_at,
          last_attempted_at, next_attempt_at, last_error, release_id,
          updated_at, reason_code
        ) values (?, ?, ?, 'provider_pending', ?, ?, ?, ?, ?, ?, ?, 'legacy_unclassified')
        """,
        (
            fixture_id,
            target_meta[0],
            target_meta[1],
            max(int(target_meta[5] or 0), 0),
            first_seen_at,
            target_meta[7],
            current_text,
            "Recovered retry history from the serving ledger; provider revalidation required",
            release_id(),
            current_text,
        ),
    )
    return True


def ledger_attempt_start(
    conn: sqlite3.Connection,
    fixture_id: int,
    now: datetime,
    league_id: int | None = None,
    season_id: int | None = None,
) -> int:
    timestamp = iso(now)
    conn.execute(
        f"""
        insert into {LEDGER_TABLE} (
          fixture_id, league_id, season_id, status, attempts, first_seen_at, last_attempted_at,
          next_attempt_at, release_id, updated_at
        ) values (?, ?, ?, 'running', 1, ?, ?, null, ?, ?)
        on conflict(fixture_id) do update set
          league_id=coalesce(excluded.league_id, {LEDGER_TABLE}.league_id),
          season_id=coalesce(excluded.season_id, {LEDGER_TABLE}.season_id),
          status='running',
          attempts={LEDGER_TABLE}.attempts + 1,
          last_attempted_at=excluded.last_attempted_at,
          next_attempt_at=null,
          -- Keep the one-time publish-lock marker across a worker crash.
          -- A completed/pending outcome still replaces this error normally.
          last_error=case
            when substr({LEDGER_TABLE}.last_error,1,length('{EXPORT_LOCK_EARLY_RETRY_MARKER}'))
                 = '{EXPORT_LOCK_EARLY_RETRY_MARKER}'
            then {LEDGER_TABLE}.last_error
            else null
          end,
          reason_code='running',
          release_id=excluded.release_id,
          updated_at=excluded.updated_at
        """,
        (fixture_id, league_id, season_id, timestamp, timestamp, release_id(), timestamp),
    )
    row = conn.execute(
        f"select attempts from {LEDGER_TABLE} where fixture_id = ?", (fixture_id,)
    ).fetchone()
    conn.commit()
    return int(row[0]) if row else 1


def backoff_time(attempt: int, now: datetime) -> str:
    minutes = (15, 30, 60, 180, 360, 720, 1440)[min(max(attempt - 1, 0), 6)]
    return iso(now + timedelta(minutes=minutes))


def stable_confirmation_time(now: datetime) -> str:
    """Schedule the second identical-payload observation without backoff."""
    return iso(now + timedelta(minutes=DEFAULT_STABLE_CONFIRMATION_MINUTES))


def export_lock_retry_decision(
    fixture_id: int,
    attempt: int,
    now: datetime,
    *,
    message: str,
    failure_class: str,
    stage: str,
    assessment: ProviderAssessment | None,
    stable_count: int,
    snapshot_id: int | None,
    prior_retry_used: bool,
) -> tuple[str, bool]:
    """Give one confirmed sparse payload an ordinary early retry after a publish lock timeout.

    This changes only the due time. The next worker still refetches, confirms
    quality, exports atomically, and checks source/serving parity under its
    existing provider, cohort, lease and writer budgets.
    """
    exact_lock_failure = (
        failure_class == "exporter" and stage == "fixture_detail_publish"
        and f"Atomic fixture-detail publish failed for fixture {fixture_id}: "
            "canceling statement due to lock timeout" in message
    )
    normal_due = backoff_time(attempt, now)
    early_due = stable_confirmation_time(now)
    eligible = (
        exact_lock_failure and not prior_retry_used and normal_due > early_due
        and type(snapshot_id) is int and snapshot_id > 0
        and assessment is not None and assessment.status == "provider_sparse"
        and stable_count >= 2
    )
    return (early_due, True) if eligible else (normal_due, prior_retry_used)


def delivery_reason_code(
    status: str,
    error: str | None = None,
    assessment: ProviderAssessment | None = None,
    explicit: str | None = None,
) -> str:
    """Return the stable machine-readable reason for one ledger transition."""
    if explicit in DELIVERY_REASON_CODES:
        return explicit
    if status == "new":
        return "new"
    if status == "running":
        return "running"
    if status in {"verified", "provider_sparse"}:
        return "accepted"
    if status == "excluded":
        return "provider_unavailable" if "no fixture" in (error or "").lower() else "excluded"
    if status == "provider_pending":
        detail = " ".join(
            value.lower()
            for value in (
                error or "",
                assessment.error if assessment else "",
            )
            if value
        )
        if "shrank" in detail or "shrink" in detail:
            return "provider_pending_shrink"
        if "optional provider" in detail or "optional metric" in detail:
            return "provider_pending_optional_metrics"
        if "identity" in detail or "lineup/player" in detail:
            return "provider_pending_identity"
        return "provider_pending_structure"
    if status == "export_failed" or status == "failed":
        detail = (error or "").lower()
        return "dependency_missing" if "foreign key" in detail or "dependency missing" in detail else "export_failed"
    if status == "verification_failed":
        return "verification_failed"
    if status == "projection_failed":
        return "projection_failed"
    return "unknown"


def update_ledger(
    conn: sqlite3.Connection,
    fixture_id: int,
    status: str,
    attempt: int,
    assessment: ProviderAssessment | None = None,
    source: DetailSnapshot | None = None,
    target: DetailSnapshot | None = None,
    error: str | None = None,
    next_attempt_at: str | None = None,
    successful: bool = False,
    payload_hash: str | None = None,
    normalized_hash: str | None = None,
    accepted_snapshot_id: int | None = None,
    stable_fetch_count: int | None = None,
    next_revalidation_at: str | None = None,
    reason_code: str | None = None,
) -> None:
    now = iso(utc_now())
    provider = assessment
    resolved_reason = delivery_reason_code(status, error, provider, reason_code)
    has_parity_evidence = source is not None and target is not None
    conn.execute(
        f"""
        update {LEDGER_TABLE}
           set status = ?,
               attempts = ?,
               next_attempt_at = ?,
               last_checked_at = ?,
               next_revalidation_at = coalesce(?, next_revalidation_at),
               last_successful_at = case when ? then ? else last_successful_at end,
               delivery_contract_version = ?,
               reason_code = ?,
               provider_status = coalesce(?, provider_status),
               provider_finished = coalesce(?, provider_finished),
               provider_team_stat_count = coalesce(?, provider_team_stat_count),
               provider_player_stat_count = coalesce(?, provider_player_stat_count),
               provider_lineup_count = coalesce(?, provider_lineup_count),
               provider_team_stat_types = coalesce(?, provider_team_stat_types),
               provider_missing_type_ids = coalesce(?, provider_missing_type_ids),
               provider_player_stat_types = coalesce(?, provider_player_stat_types),
               provider_missing_player_type_ids = coalesce(?, provider_missing_player_type_ids),
               source_snapshot = coalesce(?, source_snapshot),
               target_snapshot = coalesce(?, target_snapshot),
               last_error = ?,
               release_id = ?,
               updated_at = ?,
               last_payload_hash = coalesce(?, last_payload_hash),
               last_normalized_hash = coalesce(?, last_normalized_hash),
               stable_fetch_count = coalesce(?, stable_fetch_count),
               accepted_snapshot_id = coalesce(?, accepted_snapshot_id),
               player_stat_parity = coalesce(?, player_stat_parity),
               lineup_parity = coalesce(?, lineup_parity),
               target_player_stat_count = coalesce(?, target_player_stat_count),
               target_lineup_count = coalesce(?, target_lineup_count),
               target_team_stat_count = coalesce(?, target_team_stat_count),
               parity_checked_at = case when ? then ? else parity_checked_at end
         where fixture_id = ?
        """,
        (
            status,
            attempt,
            next_attempt_at,
            now,
            next_revalidation_at,
            1 if successful else 0,
            now,
            DELIVERY_CONTRACT_VERSION,
            resolved_reason,
            provider.fixture_status if provider else None,
            1 if provider and provider.finished else None,
            provider.team_stat_count if provider else None,
            provider.player_stat_count if provider else None,
            provider.lineup_count if provider else None,
            json_text(provider.team_stat_types) if provider else None,
            json_text(provider.missing_team_stat_type_ids) if provider else None,
            json_text(provider.player_stat_types) if provider else None,
            json_text(provider.missing_player_stat_type_ids) if provider else None,
            json_text(asdict(source)) if source else None,
            json_text(asdict(target)) if target else None,
            (error or (provider.error if provider else None) or "")[:4000] or None,
            release_id(),
            now,
            payload_hash,
            normalized_hash,
            stable_fetch_count,
            accepted_snapshot_id,
            (source.player_stat_values == target.player_stat_values) if has_parity_evidence else None,
            (source.lineup_values == target.lineup_values) if has_parity_evidence else None,
            target.player_stat_count if target else None,
            target.lineup_count if target else None,
            target.team_stat_count if target else None,
            has_parity_evidence,
            now,
            fixture_id,
        ),
    )
    if successful or status == "excluded":
        conn.execute("delete from fixture_accepted_key_rechecks where fixture_id=?", (fixture_id,))
    conn.commit()


def _json_value(raw: object) -> Json | None:
    if raw is None or raw == "":
        return None
    try:
        return Json(json.loads(str(raw)))
    except (TypeError, ValueError, json.JSONDecodeError):
        return Json({"raw": str(raw)})


def mark_provider_unavailable(
    target_url: str,
    conn: sqlite3.Connection,
    fixture_id: int,
    attempt: int,
    error: str,
    exclusion_reason: str | None = None,
    evidence: dict[str, Any] | None = None,
    assessment: ProviderAssessment | None = None,
    target_conn: Any | None = None,
    reason_code: str | None = None,
) -> str:
    """Quarantine a provider-absent target while retaining a scheduled review."""
    review_at = iso(utc_now() + timedelta(days=DEFAULT_PROVIDER_UNAVAILABLE_REVIEW_DAYS))
    resolved_reason = exclusion_reason or "SportMonks returned no fixture data for a completed target ID"
    resolved_evidence = {"attempt": attempt, "error": error[:4000]}
    if evidence:
        resolved_evidence.update(evidence)
    meta = conn.execute(
        "select league_id, season_id from fixtures where id = ?",
        (fixture_id,),
    ).fetchone()
    owns_target_conn = target_conn is None
    target = target_conn or psycopg2.connect(target_url, connect_timeout=20)
    try:
        with target.cursor() as cur:
            postponed = bool(assessment and assessment.fixture_status in {"POST", "POSTP", "POSTPONED"})
            revision_contexts = begin_core_revision(cur) if postponed else []
            # Use the same parent lock as atomic publication, including when
            # no exclusion row exists yet (row locking an absent row is unsafe).
            cur.execute("select id from public.fixtures where id = %s for update", (fixture_id,))
            if not meta:
                cur.execute(
                    "select league_id, season_id from public.fixtures where id = %s",
                    (fixture_id,),
                )
                meta = cur.fetchone()
            cur.execute(
                """
                insert into public.fixture_stats_quality_exclusions (
                  fixture_id, league_id, season_id, exclusion_type,
                  reason, next_review_at, evidence, last_checked_at, updated_at
                ) values (
                  %s, %s, %s, 'provider_unavailable', %s, %s::timestamptz,
                  %s::jsonb, now(), now()
                )
                on conflict (fixture_id) do update set
                  league_id = excluded.league_id,
                  season_id = excluded.season_id,
                  exclusion_type = case
                    when public.fixture_stats_quality_exclusions.exclusion_type = 'duplicate'
                    then public.fixture_stats_quality_exclusions.exclusion_type
                    else excluded.exclusion_type
                  end,
                  reason = case
                    when public.fixture_stats_quality_exclusions.exclusion_type = 'duplicate'
                    then public.fixture_stats_quality_exclusions.reason
                    else excluded.reason
                  end,
                  next_review_at = case
                    when public.fixture_stats_quality_exclusions.exclusion_type = 'duplicate'
                    then public.fixture_stats_quality_exclusions.next_review_at
                    else excluded.next_review_at
                  end,
                  evidence = case
                    when public.fixture_stats_quality_exclusions.exclusion_type = 'duplicate'
                    then public.fixture_stats_quality_exclusions.evidence
                    else excluded.evidence
                  end,
                  last_checked_at = now(),
                  updated_at = now()
                """,
                (
                    fixture_id,
                    int(meta[0]) if meta and meta[0] is not None else None,
                    int(meta[1]) if meta and meta[1] is not None else None,
                    resolved_reason,
                    review_at,
                    json.dumps(resolved_evidence),
                ),
            )
            if assessment and assessment.fixture_status in {"POST", "POSTP", "POSTPONED"}:
                cur.execute("update public.fixtures set status = %s, status_code = %s, home_score = null, away_score = null where id = %s",
                            (assessment.fixture_status, assessment.fixture_status, fixture_id))
                finish_core_revision(cur, revision_contexts,
                    [{"id": fixture_id, "status": assessment.fixture_status,
                      "status_code": assessment.fixture_status, "home_score": None, "away_score": None}],
                    "fixture_provider_postponement")
            capture_fixture_id(cur, fixture_id)
        target.commit()
    except Exception:
        target.rollback()
        raise
    finally:
        if owns_target_conn:
            target.close()
    if assessment and assessment.fixture_status in {"POST", "POSTP", "POSTPONED"}:
        conn.execute("update fixtures set status = ?, status_code = ?, home_score = null, away_score = null where id = ?",
                     (assessment.fixture_status, assessment.fixture_status, fixture_id))
    update_ledger(
        conn,
        fixture_id,
        "excluded",
        attempt,
        assessment=assessment,
        error=f"{resolved_reason}; {error}; quarantined until {review_at}",
        next_attempt_at=review_at,
        reason_code=reason_code or ("excluded" if exclusion_reason else "provider_unavailable"),
    )
    publish_delivery_status(target_url, conn, fixture_id, target_conn=target_conn)
    return review_at


def clear_provider_unavailable_exclusion(
    target_url: str,
    fixture_id: int,
    target_conn: Any | None = None,
) -> None:
    """Re-open a quarantined fixture only after a complete provider payload passes validation."""
    owns_target_conn = target_conn is None
    target = target_conn or psycopg2.connect(target_url, connect_timeout=20)
    try:
        with target.cursor() as cur:
            cur.execute(
                "delete from public.fixture_stats_quality_exclusions where fixture_id = %s and exclusion_type = 'provider_unavailable'",
                (fixture_id,),
            )
            capture_fixture_id(cur, fixture_id)
        target.commit()
    except Exception:
        target.rollback()
        raise
    finally:
        if owns_target_conn:
            target.close()


def persist_provider_snapshot(
    target_url: str,
    fixture_id: int,
    league_id: int | None,
    season_id: int | None,
    data: dict[str, Any],
    assessment: ProviderAssessment,
    payload_hash: str,
    normalized_hash: str,
    target_conn: Any | None = None,
    preserve_accepted: bool = True,
) -> int:
    """Persist every successful provider response before active facts publish."""
    owns_target_conn = target_conn is None
    target = target_conn or psycopg2.connect(target_url, connect_timeout=20)
    try:
        with target.cursor() as cur:
            cur.execute(
                """
                insert into public.fixture_detail_snapshots (
                  fixture_id, league_id, season_id, payload_hash,
                  normalized_hash, provider_status, quality_status,
                  payload, release_id, error, fetched_at, last_seen_at
                ) values (
                  %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s,
                  now(), now()
                )
                on conflict (fixture_id, payload_hash) do update set
                  league_id = excluded.league_id,
                  season_id = excluded.season_id,
                  normalized_hash = excluded.normalized_hash,
                  provider_status = excluded.provider_status,
                  quality_status = case when %s and fixture_detail_snapshots.quality_status = 'accepted'
                    then fixture_detail_snapshots.quality_status else excluded.quality_status end,
                  payload = case when fixture_detail_snapshots.quality_status = 'accepted'
                    then fixture_detail_snapshots.payload else excluded.payload end,
                  release_id = case when fixture_detail_snapshots.quality_status = 'accepted'
                    then fixture_detail_snapshots.release_id else excluded.release_id end,
                  error = case when fixture_detail_snapshots.quality_status = 'accepted'
                    then fixture_detail_snapshots.error else excluded.error end,
                  last_seen_at = now()
                returning id
                """,
                (
                    fixture_id,
                    league_id,
                    season_id,
                    payload_hash,
                    normalized_hash,
                    assessment.fixture_status,
                    assessment.status,
                    json_text(data),
                    release_id(),
                    assessment.error,
                    preserve_accepted,
                ),
            )
            row = cur.fetchone()
            if not row and preserve_accepted:
                cur.execute("select id from public.fixture_detail_snapshots where fixture_id = %s and payload_hash = %s",
                            (fixture_id, payload_hash))
                row = cur.fetchone()
            if not row:
                raise RuntimeError(f"Provider snapshot was not persisted for fixture {fixture_id}")
            snapshot_id = int(row[0])
        target.commit()
        return snapshot_id
    except Exception:
        target.rollback()
        raise
    finally:
        if owns_target_conn:
            target.close()


def activate_provider_snapshot(
    target_url: str,
    fixture_id: int,
    snapshot_id: int,
    target_conn: Any | None = None,
) -> None:
    """Atomically mark the snapshot accepted and link all active fixture facts."""
    owns_target_conn = target_conn is None
    target = target_conn or psycopg2.connect(target_url, connect_timeout=20)
    try:
        with target.cursor() as cur:
            for table in ("fixture_players", "fixture_statistics", "fixture_player_statistics"):
                cur.execute(
                    f"update public.{table} set provider_snapshot_id = %s where fixture_id = %s",
                    (snapshot_id, fixture_id),
                )
            cur.execute(
                """
                update public.fixture_detail_snapshots
                   set accepted_at = coalesce(accepted_at, now()), quality_status = 'accepted'
                 where id = %s and fixture_id = %s
                """,
                (snapshot_id, fixture_id),
            )
            capture_fixture_id(cur, fixture_id)
        target.commit()
    except Exception:
        target.rollback()
        raise
    finally:
        if owns_target_conn:
            target.close()


def publish_delivery_status(
    target_url: str,
    source_conn: sqlite3.Connection,
    fixture_id: int,
    target_conn: Any | None = None,
) -> None:
    """Mirror the durable source ledger into the serving database.

    The source SQLite ledger remains authoritative for retries.  This small
    serving-side projection lets the stats API explain whether a null metric
    is still pending ingestion or was explicitly classified as provider-sparse.
    """
    row = source_conn.execute(
        f"""
        select d.fixture_id,
               coalesce(d.league_id, f.league_id) as league_id,
               coalesce(d.season_id, f.season_id) as season_id,
               d.status, d.attempts, d.first_seen_at, d.last_attempted_at,
               d.next_attempt_at, d.last_checked_at, d.next_revalidation_at,
               d.last_successful_at, d.provider_status,
               d.provider_finished, d.provider_team_stat_count,
               d.provider_player_stat_count, d.provider_lineup_count,
               d.provider_team_stat_types, d.provider_missing_type_ids,
               d.provider_player_stat_types, d.provider_missing_player_type_ids,
               d.source_snapshot, d.target_snapshot, d.last_error,
               d.release_id, d.updated_at, d.last_payload_hash,
               d.last_normalized_hash, d.stable_fetch_count,
               d.accepted_snapshot_id, d.delivery_contract_version,
               d.reason_code, d.player_stat_parity, d.lineup_parity,
               d.target_player_stat_count, d.target_lineup_count,
               d.target_team_stat_count, d.parity_checked_at
          from {LEDGER_TABLE} d
          left join fixtures f on f.id = d.fixture_id
         where d.fixture_id = ?
        """,
        (fixture_id,),
    ).fetchone()
    if row is None:
        return

    values = (
        int(row["fixture_id"]),
        _int(row["league_id"]),
        _int(row["season_id"]),
        str(row["status"]),
        int(row["attempts"] or 0),
        row["first_seen_at"],
        row["last_attempted_at"],
        row["next_attempt_at"],
        row["last_checked_at"],
        row["next_revalidation_at"],
        row["last_successful_at"],
        row["provider_status"],
        bool(row["provider_finished"]),
        int(row["provider_team_stat_count"] or 0),
        int(row["provider_player_stat_count"] or 0),
        int(row["provider_lineup_count"] or 0),
        _json_value(row["provider_team_stat_types"]),
        _json_value(row["provider_missing_type_ids"]),
        _json_value(row["provider_player_stat_types"]),
        _json_value(row["provider_missing_player_type_ids"]),
        _json_value(row["source_snapshot"]),
        _json_value(row["target_snapshot"]),
        row["last_error"],
        row["release_id"],
        row["updated_at"],
        row["last_payload_hash"],
        row["last_normalized_hash"],
        int(row["stable_fetch_count"] or 0),
        row["accepted_snapshot_id"],
        int(row["delivery_contract_version"] or DELIVERY_CONTRACT_VERSION),
        row["reason_code"] or "legacy_unclassified",
        None if row["player_stat_parity"] is None else bool(row["player_stat_parity"]),
        None if row["lineup_parity"] is None else bool(row["lineup_parity"]),
        int(row["target_player_stat_count"] or 0),
        int(row["target_lineup_count"] or 0),
        int(row["target_team_stat_count"] or 0),
        row["parity_checked_at"],
    )
    owns_target_conn = target_conn is None
    target = target_conn or psycopg2.connect(target_url, connect_timeout=20)
    try:
        with target.cursor() as cur:
            hold = source_conn.execute(
                "select accepted_snapshot_id, next_attempt_at from fixture_accepted_key_rechecks where fixture_id = ?",
                (fixture_id,),
            ).fetchone()
            if hold is not None and values[3] not in {"verified", "provider_sparse", "excluded"}:
                # The candidate may have a different hash. Keep the accepted
                # status/facts and parity as a unit while exposing retry timing.
                cur.execute("""
                    update public.fixture_detail_delivery_status
                       set next_attempt_at = %s::timestamptz, reason_code = %s
                     where fixture_id = %s and accepted_snapshot_id = %s
                """, (max(hold[1], row["next_attempt_at"] or hold[1]), ACCEPTED_LOSS_REASON, fixture_id, hold[0]))
                if cur.rowcount != 1:
                    raise RuntimeError("Accepted snapshot changed while recording provider recheck")
                target.commit()
                return
            if (
                values[3] not in {"verified", "provider_sparse"}
                and row["accepted_snapshot_id"] is not None
                and row["last_normalized_hash"] is not None
            ):
                # A recheck of unchanged accepted facts can move the retry
                # ledger through running/pending/failed. Keep those facts
                # readable; a changed normalized payload keeps its fence.
                cur.execute(
                    """
                    select existing.status
                      from public.fixture_detail_delivery_status existing
                      join public.fixture_detail_snapshots accepted
                        on accepted.id = existing.accepted_snapshot_id
                       and accepted.fixture_id = existing.fixture_id
                     where existing.fixture_id = %s
                       and existing.accepted_snapshot_id = %s
                       and existing.status in ('verified', 'provider_sparse')
                       and accepted.quality_status = 'accepted'
                       and accepted.normalized_hash = %s
                     for update of existing
                    """,
                    (fixture_id, row["accepted_snapshot_id"], row["last_normalized_hash"]),
                )
                accepted_status = cur.fetchone()
                if accepted_status is not None:
                    values = values[:3] + (accepted_status[0],) + values[4:]
            cur.execute(
                f"""
                insert into public.{TARGET_STATUS_TABLE} (
                  fixture_id, league_id, season_id, status, attempts,
                  first_seen_at, last_attempted_at, next_attempt_at,
                  last_checked_at, next_revalidation_at, last_successful_at,
                  provider_status, provider_finished,
                  provider_team_stat_count, provider_player_stat_count,
                  provider_lineup_count, provider_team_stat_types,
                  provider_missing_type_ids, provider_player_stat_types,
                  provider_missing_player_type_ids, source_snapshot, target_snapshot,
                  last_error, release_id, updated_at, last_payload_hash,
                  last_normalized_hash, stable_fetch_count, accepted_snapshot_id,
                  delivery_contract_version, reason_code, player_stat_parity,
                  lineup_parity, target_player_stat_count, target_lineup_count,
                  target_team_stat_count, parity_checked_at
                ) values (
                  %s, %s, %s, %s, %s,
                  %s::timestamptz, %s::timestamptz, %s::timestamptz,
                  %s::timestamptz, %s::timestamptz, %s::timestamptz,
                  %s, %s,
                  %s, %s, %s, %s, %s, %s, %s, %s, %s,
                  %s, %s, %s::timestamptz, %s, %s, %s, %s,
                  %s, %s, %s, %s, %s, %s, %s, %s::timestamptz
                )
                on conflict (fixture_id) do update set
                  league_id = excluded.league_id,
                  season_id = excluded.season_id,
                  status = excluded.status,
                  attempts = excluded.attempts,
                  first_seen_at = excluded.first_seen_at,
                  last_attempted_at = excluded.last_attempted_at,
                  next_attempt_at = excluded.next_attempt_at,
                  last_checked_at = excluded.last_checked_at,
                  next_revalidation_at = excluded.next_revalidation_at,
                  last_successful_at = excluded.last_successful_at,
                  provider_status = excluded.provider_status,
                  provider_finished = excluded.provider_finished,
                  provider_team_stat_count = excluded.provider_team_stat_count,
                  provider_player_stat_count = excluded.provider_player_stat_count,
                  provider_lineup_count = excluded.provider_lineup_count,
                  provider_team_stat_types = excluded.provider_team_stat_types,
                  provider_missing_type_ids = excluded.provider_missing_type_ids,
                  provider_player_stat_types = excluded.provider_player_stat_types,
                  provider_missing_player_type_ids = excluded.provider_missing_player_type_ids,
                  source_snapshot = excluded.source_snapshot,
                  target_snapshot = excluded.target_snapshot,
                  last_error = excluded.last_error,
                  release_id = excluded.release_id,
                  updated_at = excluded.updated_at,
                  last_payload_hash = excluded.last_payload_hash,
                  last_normalized_hash = excluded.last_normalized_hash,
                  stable_fetch_count = excluded.stable_fetch_count,
                  accepted_snapshot_id = excluded.accepted_snapshot_id,
                  delivery_contract_version = excluded.delivery_contract_version,
                  reason_code = excluded.reason_code,
                  player_stat_parity = excluded.player_stat_parity,
                  lineup_parity = excluded.lineup_parity,
                  target_player_stat_count = excluded.target_player_stat_count,
                  target_lineup_count = excluded.target_lineup_count,
                  target_team_stat_count = excluded.target_team_stat_count,
                  parity_checked_at = excluded.parity_checked_at
                """,
                values,
            )
            capture_fixture_id(cur, fixture_id)
        target.commit()
    except Exception:
        target.rollback()
        raise
    finally:
        if owns_target_conn:
            target.close()


@dataclass(frozen=True)
class AcceptedFixtureKeys:
    snapshot_id: int
    identity: tuple[int, int, int]
    team_ids: frozenset[int]
    keys: frozenset[tuple[str, int, int, int]]
    home_away: tuple[int, int] | None = None


def accepted_fixture_keys(target_conn: Any, fixture_id: int) -> AcceptedFixtureKeys | None:
    """Compare to every serving fact for a fixture with an accepted snapshot.

    Legacy rows can lack a snapshot ID. They still need the same loss check
    because replacement of the fixture will also replace those published rows.
    """
    with target_conn.cursor() as cur:
        cur.execute("""
            select snapshot.id, f.id, f.league_id, f.season_id, f.home_team_id, f.away_team_id,
                   array(select array[t.team_id::bigint, t.type_id::bigint]
                           from public.fixture_statistics t
                          where t.fixture_id=f.id
                            and t.value is not null and t.type_id <> all(%s)),
                   array(select array[p.team_id::bigint, p.player_id::bigint, p.type_id::bigint]
                           from public.fixture_player_statistics p
                          where p.fixture_id=f.id
                            and p.value is not null and p.type_id <> all(%s)),
                   array(select array[l.team_id::bigint, l.player_id::bigint]
                           from public.fixture_players l
                          where l.fixture_id=f.id)
              from public.fixtures f
              join public.fixture_detail_delivery_status d on d.fixture_id=f.id
              join public.fixture_detail_snapshots snapshot
                on (snapshot.fixture_id, snapshot.id)=(f.id, d.accepted_snapshot_id)
             where f.id=%s and snapshot.quality_status='accepted'
        """, (list(DERIVED_STAT_TYPE_IDS), list(DERIVED_STAT_TYPE_IDS), fixture_id))
        row = cur.fetchone()
    if row is None:
        return None
    snapshot_id, fixture, league, season, home, away, team, player, lineup = row
    keys = {("team", team_id, 0, kind) for team_id, kind in team if team_id is not None}
    keys.update(("player", team_id, player_id, kind)
                for team_id, player_id, kind in player if team_id is not None and player_id is not None)
    keys.update(("lineup", team_id, player_id, 0)
                for team_id, player_id in lineup if team_id is not None and player_id is not None)
    return AcceptedFixtureKeys(
        snapshot_id, (fixture, league, season), frozenset({home, away}), frozenset(keys), (home, away),
    )


def provider_fixture_keys(
    data: dict[str, Any], accepted: AcceptedFixtureKeys,
) -> set[tuple[str, int, int, int]] | None:
    """Extract numeric provider-owned facts using the importer’s keys and parser."""
    identity = tuple(data.get(field) for field in ("id", "league_id", "season_id"))
    teams = accepted.team_ids
    stats, lineups = data.get("statistics"), data.get("lineups")
    if (identity != accepted.identity or not all(type(value) is int and value > 0 for value in identity)
            or len(teams) != 2 or set(_team_ids(data)) != teams
            or not isinstance(stats, list) or not stats or not isinstance(lineups, list) or not lineups):
        return None

    keys = set()

    def add_stat(scope: str, team: int, player: int, stat: dict[str, Any]) -> None:
        kind = _int(stat.get("type_id") or (stat.get("type") or {}).get("id"))
        # Match the importer's accepted value shape, including a reported zero.
        value = stat.get("data")
        if scope == "player":
            value = value or stat.get("value")
        if kind and kind not in DERIVED_STAT_TYPE_IDS and _extract_stat_value(value) is not None:
            keys.add((scope, team, player, kind))

    try:
        if accepted.home_away is not None:
            participants = {
                ((item.get("meta") or {}).get("location") or "").lower(): item.get("id")
                for item in data.get("participants") or []
            }
            if (participants.get("home"), participants.get("away")) != accepted.home_away:
                return None
        for stat in stats:
            team = _int(stat.get("participant_id") or stat.get("team_id"))
            if team not in teams:
                return None
            add_stat("team", team, 0, stat)
        for item in lineups:
            team = _int(item.get("team_id") or item.get("participant_id") or (item.get("team") or {}).get("id"))
            player = _int(item.get("player_id") or (item.get("player") or {}).get("id"))
            details = item.get("details")
            if team not in teams or not player or player <= 0 or not isinstance(details, list):
                return None
            keys.add(("lineup", team, player, 0))
            for detail in details:
                add_stat("player", team, player, detail)
    except (AttributeError, TypeError, ValueError, ArithmeticError):
        return None
    return keys


def grouped_key_loss(
    baseline: frozenset[tuple[str, int, int, int]], missing: set[tuple[str, int, int, int]],
) -> bool:
    if any(key[0] == "lineup" for key in missing):
        return True
    if len(missing) < 2:
        return False
    if len(missing) * 2 > sum(key[0] != "lineup" for key in baseline):
        return True
    lost_players = {(team, player) for scope, team, player, _ in missing if scope == "player"}
    for team, player in lost_players:
        subject = {key for key in baseline if key[:3] == ("player", team, player)}
        lost = len(subject & missing)
        if lost >= 2 and lost * 2 >= len(subject):
            return True
    for scope, kind in {(scope, kind) for scope, _, _, kind in missing}:
        owners = {key for key in baseline if key[0] == scope and key[3] == kind}
        if len(owners) > 1 and owners <= missing:
            return True
    return False


def accepted_key_recheck(
    conn: sqlite3.Connection,
    fixture_id: int,
    accepted: AcceptedFixtureKeys,
    provider_keys: set[tuple[str, int, int, int]] | None,
    now: datetime,
) -> tuple[str, str] | None:
    """Advance only on successful, spaced observations of the same loss."""
    missing = accepted.keys - provider_keys if provider_keys is not None else set()
    if provider_keys is not None and not grouped_key_loss(accepted.keys, missing):
        conn.execute("delete from fixture_accepted_key_rechecks where fixture_id=?", (fixture_id,))
        conn.commit()
        return None

    signature = json_text(sorted(missing)) if provider_keys is not None else None
    previous = conn.execute("""
        select accepted_snapshot_id, missing_keys, observations, first_seen_at, next_attempt_at
          from fixture_accepted_key_rechecks where fixture_id=?
    """, (fixture_id,)).fetchone()
    if signature is None:
        # An incomplete/mismatched response cannot corroborate a removal.
        observations, first = 0, now
        next_at = now + timedelta(minutes=ACCEPTED_LOSS_WINDOWS[1])
        message = "Provider detail for accepted fixture is incomplete or has conflicting identity"
    else:
        message = "Grouped provider key loss awaiting spaced rechecks"
        if previous and tuple(previous[:2]) == (accepted.snapshot_id, signature):
            if not due(previous[4], now):
                return (previous[4], message)
            observations = previous[2] + 1
            first = parse_iso(previous[3])
            if observations == len(ACCEPTED_LOSS_WINDOWS):
                # Leave the episode due until publication succeeds. A failed
                # export needs a fresh matching reply to retry.
                return None
        else:
            observations, first = 1, now
        next_at = max(
            first + timedelta(minutes=ACCEPTED_LOSS_WINDOWS[observations]),
            now + timedelta(minutes=ACCEPTED_LOSS_WINDOWS[observations] - ACCEPTED_LOSS_WINDOWS[observations - 1]),
        )
    conn.execute("""
        insert into fixture_accepted_key_rechecks values (?, ?, ?, ?, ?, ?)
        on conflict(fixture_id) do update set
          accepted_snapshot_id=excluded.accepted_snapshot_id, missing_keys=excluded.missing_keys,
          observations=excluded.observations, first_seen_at=excluded.first_seen_at,
          next_attempt_at=excluded.next_attempt_at
    """, (fixture_id, accepted.snapshot_id, signature, observations, iso(first), iso(next_at)))
    conn.commit()
    return (iso(next_at), message)


def recheck_history(conn, target, fixture_id, data, assessment, report):
    result = review(target, fixture_id, data, assessment)
    if result is None:
        return False
    status, due, disposition = result
    update_ledger(conn, fixture_id, status, 0, next_revalidation_at=iso(due))
    report.setdefault("history", []).append({"fixture_id": fixture_id, "decision": disposition})
    return True


def evaluate_accepted_key_loss(
    conn: sqlite3.Connection, target_conn: Any, fixture_id: int,
    data: dict[str, Any] | None, assessment: ProviderAssessment | None,
    attempt: int,
) -> tuple[bool, tuple[str, str] | None]:
    accepted = accepted_fixture_keys(target_conn, fixture_id)
    if accepted is None:
        conn.execute("delete from fixture_accepted_key_rechecks where fixture_id=?", (fixture_id,))
        conn.commit()
        return (False, None)
    provider_keys = (
        provider_fixture_keys(data, accepted)
        if (data is not None and assessment is not None
            and assessment.status in {"ready", "provider_sparse"}) else None
    )
    outcome = accepted_key_recheck(conn, fixture_id, accepted, provider_keys, utc_now())
    if outcome is not None:
        next_at, message = outcome
        update_ledger(
            conn, fixture_id, "provider_pending", attempt, error=message,
            next_attempt_at=next_at, reason_code=ACCEPTED_LOSS_REASON,
        )
    return (True, outcome)


def _int(value: object) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def refresh_player_projection(target_url: str, fixture_id: int) -> int:
    """Refresh all affected player-season rows after verified fixture export."""
    with psycopg2.connect(target_url, connect_timeout=20) as target_conn:
        with target_conn.cursor() as cur:
            cur.execute(
                "select public.refresh_player_stats_for_fixture(%s)",
                (fixture_id,),
            )
            row = cur.fetchone()
            return int(row[0] or 0) if row else 0


def refresh_player_projection_season(target_url: str, league_id: int, season_id: int) -> int:
    """Refresh one affected season after a bulk fixture-detail backfill."""
    with psycopg2.connect(target_url, connect_timeout=20) as target_conn:
        with target_conn.cursor() as cur:
            cur.execute(
                "select public.refresh_player_stats_season_eligible(%s, %s, null, null)",
                (league_id, season_id),
            )
            row = cur.fetchone()
            return int(row[0] or 0) if row else 0


def _provider_status(data: dict[str, Any]) -> str | None:
    state = data.get("state") or {}
    if not isinstance(state, dict):
        state = {}
    for value in (
        state.get("developer_name"),
        state.get("state"),
        state.get("short_name"),
        data.get("status"),
        data.get("status_code"),
    ):
        if value:
            return str(value).upper()
    return None


def _team_ids(data: dict[str, Any]) -> list[int]:
    values: list[int] = []
    for participant in data.get("participants") or []:
        if not isinstance(participant, dict):
            continue
        value = _int(participant.get("id") or participant.get("team_id"))
        if value and value not in values:
            values.append(value)
    for key in ("home_team_id", "away_team_id"):
        value = _int(data.get(key))
        if value and value not in values:
            values.append(value)
    return values


def assess_provider_payload(data: dict[str, Any]) -> ProviderAssessment:
    status = _provider_status(data)
    finished = status in FINISHED_STATUSES
    teams = _team_ids(data)
    stats = data.get("statistics")
    lineups = data.get("lineups")
    stats_list = stats if isinstance(stats, list) else []
    lineups_list = lineups if isinstance(lineups, list) else []
    team_types: dict[int, set[int]] = {team_id: set() for team_id in teams}
    team_stat_count = 0
    for stat in stats_list:
        if not isinstance(stat, dict):
            continue
        team_id = _int(stat.get("participant_id") or stat.get("team_id"))
        type_info = stat.get("type") or {}
        type_id = _int(stat.get("type_id") or (type_info.get("id") if isinstance(type_info, dict) else None))
        if team_id and type_id:
            team_types.setdefault(team_id, set()).add(type_id)
            team_stat_count += 1

    lineup_counts: dict[int, int] = {team_id: 0 for team_id in teams}
    lineup_identity_counts: dict[int, int] = {team_id: 0 for team_id in teams}
    player_stat_counts: dict[int, int] = {team_id: 0 for team_id in teams}
    player_types: dict[int, set[int]] = {team_id: set() for team_id in teams}
    lineup_count = 0
    player_stat_count = 0
    for lineup in lineups_list:
        if not isinstance(lineup, dict):
            continue
        team_id = _int(lineup.get("team_id") or lineup.get("participant_id") or (lineup.get("team") or {}).get("id"))
        if not team_id:
            continue
        lineup_counts[team_id] = lineup_counts.get(team_id, 0) + 1
        player_id = _int(lineup.get("player_id") or (lineup.get("player") or {}).get("id"))
        if player_id:
            lineup_identity_counts[team_id] = lineup_identity_counts.get(team_id, 0) + 1
        lineup_count += 1
        for detail in lineup.get("details") or []:
            if not isinstance(detail, dict):
                continue
            type_id = _int(detail.get("type_id") or (detail.get("type") or {}).get("id"))
            if type_id:
                player_stat_counts[team_id] = player_stat_counts.get(team_id, 0) + 1
                player_types.setdefault(team_id, set()).add(type_id)
                player_stat_count += 1

    type_output = {str(team_id): sorted(types) for team_id, types in team_types.items()}
    missing: dict[str, list[int]] = {}
    for team_id in teams:
        missing[str(team_id)] = sorted(TRACKED_TEAM_STAT_TYPES.difference(team_types.get(team_id, set())))
    player_type_output = {str(team_id): sorted(types) for team_id, types in player_types.items()}
    missing_player_types = {
        str(team_id): sorted(TRACKED_PLAYER_STAT_TYPES.difference(player_types.get(team_id, set())))
        for team_id in teams
    }

    assessment_error: str | None = None
    if not finished or len(teams) < 2:
        assessment_status = "provider_pending"
        assessment_error = (
            "provider fixture structure pending "
            f"(status={status or 'unknown'}, teams={len(teams)})"
        )
    elif keeper_conflict(data):
        assessment_status = "provider_pending"
        assessment_error = "conflicting goalkeeper minutes"
    elif not lineups_list or any(
        lineup_counts.get(team_id, 0) <= 0
        or lineup_identity_counts.get(team_id, 0) < lineup_counts.get(team_id, 0)
        or player_stat_counts.get(team_id, 0) <= 0
        for team_id in teams
    ):
        assessment_status = "provider_pending"
        incomplete_teams = [
            str(team_id)
            for team_id in teams
            if (
                lineup_counts.get(team_id, 0) <= 0
                or lineup_identity_counts.get(team_id, 0) < lineup_counts.get(team_id, 0)
                or player_stat_counts.get(team_id, 0) <= 0
            )
        ]
        assessment_error = (
            "provider lineup/player identity detail incomplete "
            f"for team ids {','.join(incomplete_teams) or 'unknown'}"
        )
    elif any(missing.get(str(team_id)) for team_id in teams):
        assessment_status = "provider_sparse"
    else:
        assessment_status = "ready"

    return ProviderAssessment(
        status=assessment_status,
        fixture_status=status,
        finished=finished,
        team_stat_types=type_output,
        missing_team_stat_type_ids=missing,
        player_stat_types=player_type_output,
        missing_player_stat_type_ids=missing_player_types,
        lineup_counts={str(team_id): count for team_id, count in lineup_counts.items()},
        player_stat_counts={str(team_id): count for team_id, count in player_stat_counts.items()},
        team_stat_count=team_stat_count,
        player_stat_count=player_stat_count,
        lineup_count=lineup_count,
        error=assessment_error,
    )


def stable_provider_sparse_assessment(
    assessment: ProviderAssessment,
    stable_fetch_count: int,
) -> ProviderAssessment | None:
    """Terminally classify a stable, structurally usable provider gap.

    SportMonks sometimes returns a finished fixture with team statistics,
    lineups, and player details, but omits identity/details for a subset of
    lineup rows.  That is provider-sparse data, not an ingestion failure. Two
    identical provider payloads are required before accepting the sparse
    revision so a temporary post-match response cannot shrink the serving
    facts.
    """
    sparse_optional_gap = assessment.status == "provider_sparse" and any(
        missing for missing in assessment.missing_team_stat_type_ids.values()
    )
    identity_gap = (
        assessment.status == "provider_pending"
        and (assessment.error or "").startswith(
            "provider lineup/player identity detail incomplete"
        )
    )
    if (
        not (sparse_optional_gap or identity_gap)
        or not assessment.finished
        or assessment.fixture_status not in FINISHED_STATUSES
        or assessment.team_stat_count <= 0
        or assessment.player_stat_count <= 0
        or assessment.lineup_count <= 0
        or stable_fetch_count < 2
        or any(count <= 0 for count in assessment.lineup_counts.values())
        or any(count <= 0 for count in assessment.player_stat_counts.values())
    ):
        return None
    return replace(
        assessment,
        status="provider_sparse",
        error=(
            f"{assessment.error or 'optional provider stat types are absent'}; provider-sparse classification confirmed "
            f"after {stable_fetch_count} identical finished payloads"
        ),
    )


def is_non_competitive_provider_assessment(assessment: ProviderAssessment) -> bool:
    """Return true only for explicit provider statuses that cannot be played."""
    return (
        assessment.status == "provider_pending"
        and assessment.fixture_status in NON_COMPETITIVE_STATUSES
    )


def _numeric(value: object) -> int | float | None:
    if value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return int(parsed) if parsed.is_integer() else parsed


def source_snapshot(conn: sqlite3.Connection, fixture_id: int) -> DetailSnapshot:
    team_types: dict[str, set[int]] = {}
    team_values: dict[str, int | float | None] = {}
    player_values: dict[str, int | float | None] = {}
    lineup_values: dict[str, tuple[object, ...]] = {}

    rows = conn.execute(
        "select team_id, type_id, max(value) as value from fixture_statistics where fixture_id=? group by team_id,type_id",
        (fixture_id,),
    ).fetchall()
    for row in rows:
        team_id, type_id = _int(row[0]), _int(row[1])
        if team_id is None or type_id is None:
            continue
        team_types.setdefault(str(team_id), set()).add(type_id)
        team_values[f"{team_id}:{type_id}"] = _numeric(row[2])

    rows = conn.execute(
        "select player_id, team_id, type_id, max(value) as value from fixture_player_statistics where fixture_id=? group by player_id,team_id,type_id",
        (fixture_id,),
    ).fetchall()
    for row in rows:
        player_id, team_id, type_id = _int(row[0]), _int(row[1]), _int(row[2])
        if player_id is None or type_id is None:
            continue
        key = f"{player_id}:{team_id or 0}:{type_id}"
        player_values[key] = _numeric(row[3])

    rows = conn.execute(
        "select player_id, team_id, is_starter, minutes_played from fixture_players where fixture_id=?",
        (fixture_id,),
    ).fetchall()
    for row in rows:
        player_id = _int(row[0])
        if player_id is None:
            continue
        key = f"{player_id}:{_int(row[1]) or 0}"
        lineup_values[key] = (row[2], row[3])

    team_stat_count = len(team_values)
    player_stat_count = len(player_values)
    return DetailSnapshot(
        fixture_id=fixture_id,
        team_stat_count=team_stat_count,
        player_stat_count=player_stat_count,
        lineup_count=len(lineup_values),
        team_stat_types={key: sorted(value) for key, value in team_types.items()},
        team_stat_values=team_values,
        player_stat_values=player_values,
        lineup_values=lineup_values,
    )


def source_ready(snapshot: DetailSnapshot, assessment: ProviderAssessment) -> bool:
    for team_id in assessment.team_stat_types:
        # Team-stat rows are per-metric optional. A finished provider payload
        # can legitimately contain no team-stat rows at all, in which case
        # every tracked team metric remains NULL and is inventoried as sparse.
        # Lineups and player details remain mandatory because this delivery
        # pipeline also owns the player-stat read model.
        if snapshot.team_stat_types.get(team_id) and not any(
            key.startswith(f"{team_id}:") for key in snapshot.team_stat_values
        ):
            return False
    if snapshot.lineup_count <= 0 or snapshot.player_stat_count <= 0:
        return False
    return all(
        sum(1 for key in snapshot.lineup_values if key.endswith(f":{team_id}")) > 0
        for team_id in assessment.team_stat_types
    ) and all(
        sum(1 for key in snapshot.player_stat_values if key.split(":")[1] == str(team_id)) > 0
        for team_id in assessment.team_stat_types
    )


def target_snapshot(target_conn: Any, fixture_id: int) -> DetailSnapshot:
    team_types: dict[str, set[int]] = {}
    team_values: dict[str, int | float | None] = {}
    player_values: dict[str, int | float | None] = {}
    lineup_values: dict[str, tuple[object, ...]] = {}
    with target_conn.cursor() as cur:
        cur.execute(
            "select team_id, type_id, max(value) from public.fixture_statistics where fixture_id=%s group by team_id,type_id",
            (fixture_id,),
        )
        for row in cur.fetchall():
            team_id, type_id = _int(row[0]), _int(row[1])
            if team_id is None or type_id is None:
                continue
            team_types.setdefault(str(team_id), set()).add(type_id)
            team_values[f"{team_id}:{type_id}"] = _numeric(row[2])
        cur.execute(
            "select player_id, team_id, type_id, max(value) from public.fixture_player_statistics where fixture_id=%s group by player_id,team_id,type_id",
            (fixture_id,),
        )
        for row in cur.fetchall():
            player_id, team_id, type_id = _int(row[0]), _int(row[1]), _int(row[2])
            if player_id is None or type_id is None:
                continue
            player_values[f"{player_id}:{team_id or 0}:{type_id}"] = _numeric(row[3])
        cur.execute(
            "select player_id, team_id, is_starter, minutes_played from public.fixture_players where fixture_id=%s",
            (fixture_id,),
        )
        for row in cur.fetchall():
            player_id = _int(row[0])
            if player_id is None:
                continue
            lineup_values[f"{player_id}:{_int(row[1]) or 0}"] = (row[2], row[3])
    return DetailSnapshot(
        fixture_id=fixture_id,
        team_stat_count=len(team_values),
        player_stat_count=len(player_values),
        lineup_count=len(lineup_values),
        team_stat_types={key: sorted(value) for key, value in team_types.items()},
        team_stat_values=team_values,
        player_stat_values=player_values,
        lineup_values=lineup_values,
    )


def compare_snapshots(source: DetailSnapshot, target: DetailSnapshot) -> list[str]:
    problems: list[str] = []
    if source.team_stat_values != target.team_stat_values:
        missing = sorted(set(source.team_stat_values) - set(target.team_stat_values))
        extra = sorted(set(target.team_stat_values) - set(source.team_stat_values))
        changed = sorted(
            key for key in set(source.team_stat_values).intersection(target.team_stat_values)
            if source.team_stat_values[key] != target.team_stat_values[key]
        )
        if missing:
            problems.append(f"target missing team-stat keys: {missing[:20]}")
        if extra:
            problems.append(f"target has extra team-stat keys: {extra[:20]}")
        if changed:
            problems.append(f"team-stat values differ: {changed[:20]}")
    if source.player_stat_values != target.player_stat_values:
        problems.append(
            "player-stat parity differs "
            f"(source={len(source.player_stat_values)} target={len(target.player_stat_values)})"
        )
    if source.lineup_values != target.lineup_values:
        problems.append(
            "lineup parity differs "
            f"(source={len(source.lineup_values)} target={len(target.lineup_values)})"
        )
    return problems


def store_provider_detail(
    engine: Any,
    client: SportMonksClient,
    fixture_id: int,
    data: dict[str, Any],
    assessment: ProviderAssessment,
    *,
    ensure_schema: bool = True,
) -> DetailSnapshot:
    session = None
    try:
        from jxd.db import get_session

        session = get_session(engine)
        service = SyncService(client, session)
        if ensure_schema:
            service.ensure_schema()
        # The worker already persists row counts and parity evidence.  Avoid
        # emitting one log line per provider stat/player detail on every
        # 15-minute run.
        # This worker only needs normalized fields for its source snapshot and
        # the downstream exporter. Avoid persisting the complete provider JSON
        # into every fixture/detail row; that redundant payload was exhausting
        # the VPS SQLite filesystem during repeated retries.
        service._store_fixture_raw(
            data,
            log_changes=False,
            full_detail=True,
            retain_raw=False,
        )
        session.flush()
        # Flush the SQLAlchemy session, then use its bind through a direct
        # connection so the validation sees exactly the rows being committed.
        snapshot = source_snapshot_from_session(session, fixture_id)
        if not source_ready(snapshot, assessment):
            raise ProviderDetailIncompleteError("provider payload was accepted but source detail rows are incomplete")
        session.commit()
        return snapshot
    except Exception:
        if session is not None:
            session.rollback()
        raise
    finally:
        if session is not None:
            session.close()


def source_snapshot_from_session(session: Any, fixture_id: int) -> DetailSnapshot:
    team_types: dict[str, set[int]] = {}
    team_values: dict[str, int | float | None] = {}
    player_values: dict[str, int | float | None] = {}
    lineup_values: dict[str, tuple[object, ...]] = {}
    for row in session.query(FixtureStatistic).filter(FixtureStatistic.fixture_id == fixture_id).all():
        team_id, type_id = _int(row.team_id), _int(row.type_id)
        if team_id is None or type_id is None:
            continue
        key = f"{team_id}:{type_id}"
        team_types.setdefault(str(team_id), set()).add(type_id)
        current = team_values.get(key)
        value = _numeric(row.value)
        if current is None or (value is not None and value > current):
            team_values[key] = value
    for row in session.query(FixturePlayerStatistic).filter(FixturePlayerStatistic.fixture_id == fixture_id).all():
        player_id, team_id, type_id = _int(row.player_id), _int(row.team_id), _int(row.type_id)
        if player_id is None or type_id is None:
            continue
        player_values[f"{player_id}:{team_id or 0}:{type_id}"] = _numeric(row.value)
    for row in session.query(FixturePlayer).filter(FixturePlayer.fixture_id == fixture_id).all():
        player_id = _int(row.player_id)
        if player_id is not None:
            lineup_values[f"{player_id}:{_int(row.team_id) or 0}"] = (row.is_starter, row.minutes_played)
    return DetailSnapshot(
        fixture_id=fixture_id,
        team_stat_count=len(team_values),
        player_stat_count=len(player_values),
        lineup_count=len(lineup_values),
        team_stat_types={key: sorted(value) for key, value in team_types.items()},
        team_stat_values=team_values,
        player_stat_values=player_values,
        lineup_values=lineup_values,
    )


def export_fixture(
    fixture_id: int,
    leagues: Sequence[int],
    report_path: str,
    snapshot_id: int | None = None,
) -> subprocess.CompletedProcess[str]:
    command = [
        sys.executable,
        str(Path(__file__).with_name("export_to_supabase.py")),
        "--strict",
        "--leagues",
        ",".join(str(value) for value in leagues),
        "--fixture-ids",
        str(fixture_id),
        "--protect-empty-detail",
        "--require-detail",
        "--atomic-fixture-detail",
        "--skip-odds-snapshots",
        "--skip-odds-outcomes",
        "--skip-prune",
        "--report-json",
        report_path,
    ]
    if snapshot_id is not None:
        command.extend(["--provider-snapshot-id", str(snapshot_id)])
    LOG.info("Exporting verified fixture detail: fixture_id=%s", fixture_id)
    return subprocess.run(command, text=True, capture_output=True, check=False)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--leagues", default=None)
    parser.add_argument("--fixture-ids", default=None, help="Explicit fixture IDs for repair/certification.")
    parser.add_argument(
        "--season-ids",
        default=None,
        help="Restrict target-queue selection to comma-separated season IDs.",
    )
    parser.add_argument("--hours-back", type=int, default=int(os.environ.get("POSTMATCH_DETAIL_HOURS_BACK", str(DEFAULT_HOURS_BACK))))
    parser.add_argument("--limit", type=int, default=int(os.environ.get("POSTMATCH_DETAIL_LIMIT", str(DEFAULT_LIMIT))))
    parser.add_argument("--grace-minutes", type=int, default=int(os.environ.get("POSTMATCH_DETAIL_GRACE_MINUTES", str(DEFAULT_GRACE_MINUTES))))
    parser.add_argument("--force", action="store_true", help="Reprocess fixtures even when the ledger says verified.")
    parser.add_argument(
        "--batch-projection",
        action="store_true",
        help="Refresh each affected player-stat season once after all fixture exports instead of once per fixture.",
    )
    parser.add_argument(
        "--target-queue",
        action=argparse.BooleanOptionalAction,
        default=os.environ.get("POSTMATCH_DETAIL_TARGET_QUEUE", "1").lower() not in {"0", "false", "no"},
        help="Select missing/due completed fixtures from the serving database as well as the source queue.",
    )
    parser.add_argument("--no-fail-on-sla-breach", action="store_true")
    parser.add_argument("--postponement-status-evidence", default=None,
                        help="Independent provider-status capture JSON; defaults to non-mutating offline evaluation.")
    parser.add_argument("--postponement-provider-budget", type=int, default=0,
                        help="Approved single-attempt provider requests for this isolated run (1-3; default disabled).")
    parser.add_argument("--postponement-observe-status", action="store_true",
                        help="Separately approved status observation only; never delivers details or removes quarantine.")
    parser.add_argument("--postponement-publish-details", action="store_true",
                        help="Withdrawn; always rejected before any access.")
    parser.add_argument("--report-json", default=None)
    return parser


def revalidation_fixture_status(payload: dict) -> str:
    """Reject conflicting status families only in the opt-in revalidation path."""
    state = payload.get("state")
    if state is None:
        state = {}
    if not isinstance(state, dict):
        raise ProviderDetailIncompleteError("Malformed revalidation fixture state")
    values = [state.get(key) for key in ("developer_name", "state", "short_name")]
    values += [payload.get(key) for key in ("status", "status_code")]
    statuses = []
    for value in values:
        if value is None or value == "":
            continue
        if not isinstance(value, str) or not value.strip():
            raise ProviderDetailIncompleteError("Malformed revalidation fixture status")
        statuses.append(value.strip().upper())
    if not statuses:
        raise ProviderDetailIncompleteError("Missing revalidation fixture status")
    aliases = {"POST": "POSTPONED", "CANC": "CANCELLED", "CANCELED": "CANCELLED",
               "ABAN": "ABANDONED"}
    families = {"FINAL" if value in FINISHED_STATUSES else aliases.get(value, value) for value in statuses}
    if len(families) != 1:
        raise ProviderDetailIncompleteError(f"Contradictory revalidation fixture statuses: {', '.join(statuses)}")
    return statuses[0]


def strict_status_identity(payload: dict, expected: dict | None = None) -> tuple[int, set[int]]:
    """Provider identifiers are exact integers, never coerced by ordinary ingestion helpers."""
    def identifier(value: object) -> int:
        if type(value) is not int or value <= 0:
            raise ValueError("Status identity must be an exact positive integer")
        return value
    fixture_id = identifier(payload.get("id"))
    participants = payload.get("participants")
    if not isinstance(participants, list) or len(participants) != 2 or any(not isinstance(p, dict) for p in participants):
        raise ValueError("Status evidence requires exactly two team participants")
    teams = [identifier(p.get("id")) for p in participants]
    if len(set(teams)) != 2:
        raise ValueError("Duplicate status team identities")
    if expected is not None and (fixture_id != expected["fixture_id"]
            or set(teams) != {expected["home_team_id"], expected["away_team_id"]}):
        raise ValueError("Status identities differ from trusted fixture metadata")
    for participant in participants:
        if "team_id" in participant and identifier(participant["team_id"]) != participant["id"]:
            raise ValueError("Inconsistent participant team identity")
    located = {}
    for participant in participants:
        if "meta" not in participant:
            continue
        meta = participant["meta"]
        if not isinstance(meta, dict):
            raise ValueError("Malformed participant metadata")
        if "location" not in meta:
            continue
        location = meta["location"]
        if type(location) is not str or location not in {"home", "away"} or location in located:
            raise ValueError("Contradictory participant side identities")
        located[location] = participant["id"]
        if expected is not None and participant["id"] != expected[location + "_team_id"]:
            raise ValueError("Participant side differs from trusted fixture metadata")
    if any(key in payload for key in ("home_team_id", "away_team_id")):
        sides = [identifier(payload.get(key)) for key in ("home_team_id", "away_team_id")]
        if len(set(sides)) != 2 or set(sides) != set(teams):
            raise ValueError("Inconsistent home/away team identities")
        if expected is not None and sides != [expected["home_team_id"], expected["away_team_id"]]:
            raise ValueError("Home/away identities differ from trusted metadata")
        if any(payload[location + "_team_id"] != team for location, team in located.items()):
            raise ValueError("Participant and top-level side identities disagree")
    return fixture_id, set(teams)


def strict_status_metadata(exclusion: dict) -> None:
    values = [exclusion.get(key) for key in ("fixture_id", "home_team_id", "away_team_id")]
    if any(type(value) is not int or value <= 0 for value in values) or values[1] == values[2]:
        raise ValueError("Malformed trusted fixture/quarantine identity")
    try:
        postponement_episode_instant(exclusion.get("first_identified_at"))
    except (AttributeError, TypeError, ValueError, OverflowError):
        raise ValueError("Malformed quarantine episode identity") from None


def postponement_review_eligible(exclusion: dict, evidence: dict, now: datetime) -> bool:
    """Status evidence permits a review, never publication or quarantine removal."""
    if not isinstance(evidence, dict) or not isinstance(exclusion, dict):
        return False
    payload = evidence.get("payload")
    if not isinstance(payload, dict) or evidence.get("source") != "fixture_core_provider_response":
        return False
    observed = parse_iso(evidence.get("observed_at"))
    if observed is None or datetime.fromisoformat(str(evidence["observed_at"]).replace("Z", "+00:00")).tzinfo is None:
        return False
    excluded_at = parse_iso(exclusion.get("last_checked_at"))
    prior_evidence = exclusion.get("evidence")
    if not isinstance(prior_evidence, dict):
        return False
    old_status = prior_evidence.get("provider_status")
    try:
        strict_status_metadata(exclusion)
        fixture_id, teams = strict_status_identity(payload, exclusion)
        status = revalidation_fixture_status(payload)
    except (ProviderDetailIncompleteError, ValueError) as exc:
        LOG.warning("Postponement evidence rejected: %s", exc)
        return False
    return bool(
        exclusion.get("exclusion_type") == "provider_unavailable"
        and old_status in {"POST", "POSTPONED"}
        and fixture_id == exclusion.get("fixture_id")
        and evidence.get("payload_sha256") == provider_payload_hash(payload)
        and observed and excluded_at and excluded_at < observed <= now
        and now - observed <= timedelta(hours=24)
        and status in FINISHED_STATUSES
        and teams == {exclusion.get("home_team_id"), exclusion.get("away_team_id")}
    )


def postponement_episode_instant(value: Any) -> datetime:
    """Accept only explicit instants representable without losing timestamp precision."""
    if type(value) is str:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)", value):
            raise ValueError("Unsafe quarantine episode timestamp")
        # RFC3339 -00:00 denotes an unknown, rather than trusted, offset.
        if value.endswith("-00:00"):
            raise ValueError("Unknown quarantine episode offset")
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Quarantine episode requires an explicit timezone")
    return value.astimezone(timezone.utc)


def claim_postponement_review(conn: sqlite3.Connection, exclusion: dict, evidence: dict, now: datetime,
                             claim_ref: dict | None = None) -> bool:
    """Reserve before requesting: crashes spend an attempt, rather than retrying unboundedly."""
    instant = postponement_episode_instant(exclusion["first_identified_at"])
    exclusion_key = instant.isoformat(timespec="microseconds")
    now = postponement_episode_instant(now)
    try:
        conn.execute("begin immediate")
        conn.execute("""create table if not exists fixture_postponement_reviews (
            fixture_id integer not null, exclusion_key text not null, attempt integer not null,
            claimed_at text not null, evidence text not null, original_exclusion text not null,
            outcome text not null default 'claimed', observation text,
            primary key (fixture_id, exclusion_key, attempt)
        )""")
        if "observation" not in {row[1] for row in conn.execute("pragma table_info(fixture_postponement_reviews)")}:
            conn.execute("alter table fixture_postponement_reviews add column observation text")
        history = conn.execute("""select exclusion_key, claimed_at, outcome, original_exclusion
            from fixture_postponement_reviews where fixture_id = ?""", (exclusion["fixture_id"],)).fetchall()
        rows = []
        try:
            for key, claimed_at, outcome, provenance in history:
                previous = postponement_episode_instant(key)
                original = json.loads(provenance)
                if (original.get("fixture_id") != exclusion["fixture_id"]
                        or postponement_episode_instant(original.get("first_identified_at")) != previous):
                    raise ValueError("Unreconciled legacy quarantine provenance")
                claimed = postponement_episode_instant(claimed_at)
                if previous == instant:
                    rows.append((claimed, outcome))
        except (ValueError, TypeError, AttributeError, OverflowError):
            conn.rollback()
            return False
        if len(rows) >= 3 or any(row[1] == "verified" for row in rows) or (
            rows and now - max(row[0] for row in rows) < timedelta(hours=24)
        ):
            conn.rollback()
            return False
        conn.execute("""insert into fixture_postponement_reviews
            (fixture_id, exclusion_key, attempt, claimed_at, evidence, original_exclusion)
            values (?, ?, ?, ?, ?, ?)""",
            (exclusion["fixture_id"], exclusion_key, len(rows) + 1, now.isoformat(timespec="microseconds"),
             json_text(evidence), json.dumps(exclusion, sort_keys=True, default=str)))
        conn.commit()
        if claim_ref is not None:
            claim_ref.update(fixture_id=exclusion["fixture_id"], exclusion_key=exclusion_key, attempt=len(rows) + 1)
        return True
    except Exception:
        conn.rollback()
        raise


def postponement_exclusions(target_url: str, captures: list[dict]) -> dict[int, dict]:
    if not isinstance(captures, list) or not 1 <= len(captures) <= 3:
        raise ValueError("Postponement evidence requires 1-3 captures")
    if any(not isinstance(capture, dict) or not isinstance(capture.get("payload"), dict)
           or type(capture["payload"].get("id")) is not int or capture["payload"]["id"] <= 0 for capture in captures):
        raise ValueError("Malformed postponement capture identity")
    ids = list(dict.fromkeys(capture["payload"]["id"] for capture in captures))
    with psycopg2.connect(target_url, connect_timeout=20,
                          options="-c default_transaction_read_only=on") as target:
        with target.cursor() as cur:
            cur.execute("""select x.fixture_id, x.exclusion_type, x.first_identified_at,
                x.last_checked_at, x.evidence, x.reason, x.next_review_at,
                f.home_team_id, f.away_team_id
                from public.fixture_stats_quality_exclusions x join public.fixtures f on f.id = x.fixture_id
                where x.fixture_id = any(%s)""", (ids,))
            rows = [dict(zip(
                ("fixture_id", "exclusion_type", "first_identified_at", "last_checked_at", "evidence", "reason", "next_review_at", "home_team_id", "away_team_id"), row))
                for row in cur.fetchall()]
            for row in rows:
                strict_status_metadata(row)
                if row["fixture_id"] not in ids:
                    raise ValueError("Unexpected quarantine identity")
            if len({row["fixture_id"] for row in rows}) != len(rows):
                raise ValueError("Duplicate quarantine metadata")
            return {row["fixture_id"]: row for row in rows}


def select_postponement_reviews(conn: sqlite3.Connection, target_url: str, captures: list[dict], budget: int,
                               rejections: list[dict] | None = None, exclusions: dict | None = None,
                               claims: dict | None = None) -> list[int]:
    if not 1 <= budget <= 3:
        raise ValueError("Postponement review requires an approved budget of 1-3")
    if exclusions is None:
        exclusions = postponement_exclusions(target_url, captures)
    selected = []
    now = utc_now()
    for capture in captures:
        exclusion = exclusions.get(int(capture["payload"]["id"]))
        if not exclusion or not postponement_review_eligible(exclusion, capture, now):
            if rejections is not None:
                rejections.append({"fixture_id": capture["payload"]["id"], "reason": "Evidence rejected or no matching postponement quarantine"})
            continue
        claim = {}
        if not claim_postponement_review(conn, exclusion, capture, now, claim):
            if rejections is not None:
                rejections.append({"fixture_id": exclusion["fixture_id"], "reason": "Persistent attempt limit, completed episode, or 24-hour spacing blocks this request"})
            continue
        selected.append(exclusion["fixture_id"])
        if claims is not None:
            claims[exclusion["fixture_id"]] = claim
        if len(selected) >= budget:
            break
    return selected


def finish_postponement_review(conn: sqlite3.Connection, claim: dict, outcome: str, observation: dict | None = None) -> None:
    updated = conn.execute("""update fixture_postponement_reviews set outcome = ?, observation = ?
        where fixture_id = ? and exclusion_key = ? and attempt = ? and outcome = 'claimed'""",
        (outcome, json_text(observation) if observation is not None else None,
         claim["fixture_id"], claim["exclusion_key"], claim["attempt"]))
    if updated.rowcount != 1:
        conn.rollback()
        raise ValueError("Reserved postponement claim is missing or already completed")
    conn.commit()


def postponement_provider_request(client: SportMonksClient, method: str, endpoint: str, params: dict) -> dict:
    """One HTTP attempt, including no redirects; the durable claim owns retries."""
    try:
        response = requests.request(method, client.base_url + endpoint,
            params={**params, "api_token": client.api_token},
            timeout=min(client.timeout, 20), allow_redirects=False)
    except requests.RequestException:
        raise RuntimeError("Postponement provider request failed; reserved attempt consumed") from None
    if response.status_code != 200:
        raise RuntimeError(f"Postponement provider returned HTTP {response.status_code}; reserved attempt consumed")
    return response.json()


def review_postponement_status_only(conn: sqlite3.Connection, target_url: str, captures: list[dict], report: dict) -> None:
    """Evaluate supplied evidence with SELECT-only access; never claim or fetch."""
    exclusions = postponement_exclusions(target_url, captures)
    report["postponement_revalidation"]["observations"] = []
    for capture in captures:
        fixture_id = capture["payload"]["id"]
        try:
            data = capture["payload"]
            revalidation_fixture_status(data)
            if not postponement_review_eligible(exclusions.get(fixture_id, {}), capture, utc_now()):
                raise ProviderDetailIncompleteError("Evidence is stale, untrusted, non-final, or does not match the postponement quarantine")
            report["postponement_revalidation"]["observations"].append(
                {"fixture_id": fixture_id, "fixture_status": revalidation_fixture_status(data),
                 "candidate_for_separate_repair": True, "detail_completeness": "not_assessed",
                 "publication_authorized": False, "quarantine_modified": False})
        except Exception as exc:
            report["failed"].append({"fixture_id": fixture_id, "stage": "postponement_status_review", "error": str(exc)})


def observe_postponement_status(conn: sqlite3.Connection, captures: list[dict], report: dict,
                               exclusions: dict | None = None, claims: dict | None = None) -> None:
    """Consume durable claims and record status evidence locally, never deliver facts."""
    client = SportMonksClient()
    client.timeout = min(client.timeout, 20)
    for fixture_id in report["fixture_ids"]:
        observation = {"fixture_id": fixture_id, "observed_at": iso(utc_now()),
                       "classification": "request_failed", "candidate_for_separate_repair": False,
                       "detail_completeness": "not_assessed", "publication_authorized": False,
                       "quarantine_modified": False}
        try:
            report["provider_calls"] += 1
            payload = postponement_provider_request(client, "GET", f"fixtures/{fixture_id}",
                                                    {"include": "participants;state"})
            data = payload.get("data") if isinstance(payload, dict) else None
            observation["provider_payload"] = data
            approved = next(capture["payload"] for capture in captures if capture["payload"]["id"] == fixture_id)
            if (not isinstance(data, dict) or strict_status_identity(data, (exclusions or {}).get(fixture_id)) != strict_status_identity(approved)
                    or data["id"] != fixture_id):
                raise ProviderDetailIncompleteError("Provider status observation identity differs from approved evidence")
            status = revalidation_fixture_status(data)
            observation["fixture_status"] = status
            observation["payload_sha256"] = provider_payload_hash(data)
            classification = ("final_status_observed" if status in FINISHED_STATUSES else
                              "postponed" if status in {"POST", "POSTPONED"} else
                              "cancelled" if status in {"CANC", "CANCELLED", "CANCELED"} else
                              "abandoned" if status in {"ABAN", "ABANDONED"} else "unknown_or_non_final")
            observation["classification"] = classification
            observation["candidate_for_separate_repair"] = status in FINISHED_STATUSES
            if status not in FINISHED_STATUSES:
                report["failed"].append({"fixture_id": fixture_id, "error": f"Status observation is not final: {status}"})
        except Exception as exc:
            observation["classification"] = "blocked_or_failed"
            observation["diagnostic"] = str(exc)
            report["failed"].append({"fixture_id": fixture_id, "error": str(exc)})
        finally:
            finish_postponement_review(conn, claims[fixture_id], observation["classification"], observation)
        report["postponement_revalidation"]["observations"].append(observation)


def acquire_postponement_lock() -> int | None:
    """Use the production wrapper's flock and verify any inherited descriptor."""
    path = os.environ.get("ODDS_SYNC_LOCK_FILE", "/var/lock/odds-sync.lock")
    if not path or not Path(path).is_absolute():
        raise SystemExit("Canonical lock path must be absolute")
    path = os.path.realpath(path)
    alternate = os.environ.get("STATS_RECONCILE_LOCK_PATH")
    if alternate is not None and (not Path(alternate).is_absolute() or os.path.realpath(alternate) != path):
        raise SystemExit("Conflicting canonical lock configuration")
    inherited = None
    try:
        state = os.stat(path)
        descriptor = os.fstat(9)
        if (state.st_dev, state.st_ino) == (descriptor.st_dev, descriptor.st_ino):
            inherited = 9
    except OSError:
        pass
    if os.environ.get("STATS_RECONCILE_LOCK_HELD") == "1" and inherited is None:
        raise SystemExit("Inherited canonical lock descriptor is missing or mismatched")
    if inherited is not None:
        try:
            lease = int(os.environ.get("ODDS_SYNC_P3_MAX_DURATION_SECONDS", "0"))
        except ValueError:
            lease = 0
        if not 1 <= lease <= 120:
            raise SystemExit("Inherited observation requires a canonical wrapper lease of at most 120 seconds")
        fd = os.dup(inherited)
    else:
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        current = os.stat(path)
        owned = os.fstat(fd)
        if (current.st_dev, current.st_ino) != (owned.st_dev, owned.st_ino):
            raise SystemExit("Canonical lock file identity changed")
        return fd
    except BlockingIOError:
        os.close(fd)
        return None
    except BaseException:
        os.close(fd)
        raise


def run_postponement_revalidation(args: argparse.Namespace) -> int:
    """Both status modes return before ordinary detail-delivery orchestration."""
    if (not isinstance(args.postponement_status_evidence, str) or not args.postponement_status_evidence.strip()
            or args.force or args.fixture_ids or args.batch_projection or args.report_json):
        raise SystemExit("Status revalidation requires evidence; force, fixture IDs, projection and report files are prohibited")
    active = args.postponement_observe_status
    if (active and not 1 <= args.postponement_provider_budget <= 3) or (not active and args.postponement_provider_budget != 0):
        raise SystemExit("Only explicit status observation accepts a provider budget of 1-3; offline review requires zero")
    target_url = os.environ.get("SUPABASE_DB_URL_SESSION") or os.environ.get("SUPABASE_DB_URL")
    if not target_url:
        raise SystemExit("A database URL is required for read-only quarantine inspection")
    report = {"fixture_ids": [], "provider_calls": 0, "failed": [], "status": "status_review_only",
              "postponement_revalidation": {"mode": "provider_status_observation" if active else "offline_review",
                  "publication_authorized": False, "quarantine_modified": False, "detail_completeness": "not_assessed",
                  "observations": [], "rejections": []}}
    conn = None
    lock_fd = None
    try:
        path = Path(args.postponement_status_evidence)
        if not path.is_file() or path.stat().st_size > 2_000_000:
            raise ValueError("Evidence must be a regular JSON file of at most 2 MB")
        captures = json.loads(path.read_text(encoding="utf-8"))
        if (not isinstance(captures, list) or not 1 <= len(captures) <= 3
                or any(not isinstance(item, dict) or not isinstance(item.get("payload"), dict)
                       or type(item["payload"].get("id")) is not int or item["payload"]["id"] <= 0
                       for item in captures)):
            raise ValueError("Evidence requires 1-3 valid fixture captures")
        for capture in captures:
            payload = capture["payload"]
            try:
                strict_status_identity(payload)
                status = revalidation_fixture_status(payload)
                observed = datetime.fromisoformat(str(capture.get("observed_at")).replace("Z", "+00:00"))
                if (capture.get("source") != "fixture_core_provider_response"
                        or capture.get("payload_sha256") != provider_payload_hash(payload)
                        or observed.tzinfo is None or not timedelta(0) <= utc_now() - observed <= timedelta(hours=24)
                        or status not in FINISHED_STATUSES):
                    raise ValueError("Stale, untrusted, non-final or malformed status evidence")
            except (ProviderDetailIncompleteError, TypeError, ValueError) as exc:
                raise ValueError(str(exc)) from None
        if active:
            import signal
            if (signal.getsignal(signal.SIGALRM) != signal.SIG_DFL
                    or signal.SIGALRM in signal.pthread_sigmask(signal.SIG_BLOCK, set())
                    or not 0 < signal.getitimer(signal.ITIMER_REAL)[0] <= 120):
                raise SystemExit("Active observation requires the hard-deadline status entry point")
            if not Path(SOURCE_DB).is_absolute():
                raise SystemExit("Active observation requires an absolute persistent JXD_DB_PATH")
            lock_fd = acquire_postponement_lock()
            if lock_fd is None:
                raise SystemExit("Canonical spool lock is busy; no status observation started")
            exclusions = postponement_exclusions(target_url, captures)
            for capture in captures:
                original = exclusions.get(capture["payload"]["id"])
                if original is not None:
                    strict_status_identity(capture["payload"], original)
            conn = source_connection()
            claims = {}
            report["fixture_ids"] = select_postponement_reviews(conn, target_url, captures, args.postponement_provider_budget,
                report["postponement_revalidation"]["rejections"], exclusions=exclusions, claims=claims)
            if report["fixture_ids"]:
                observe_postponement_status(conn, captures, report, exclusions, claims)
            else:
                report["status"] = "no_eligible_or_budget_available_status_observations"
        else:
            review_postponement_status_only(None, target_url, captures, report)
        if report["failed"]:
            report["status"] = "status_evidence_rejected"
        elif report["fixture_ids"]:
            report["status"] = "status_observations_recorded_locally"
    except (ValueError, OSError) as exc:
        report["failed"].append({"stage": "postponement_status_review", "error": str(exc)})
        report["postponement_revalidation"]["rejections"].append({"reason": str(exc)})
        report["status"] = "status_evidence_rejected"
    finally:
        try:
            if conn is not None:
                conn.close()
        finally:
            if lock_fd is not None:
                os.close(lock_fd)
    print(json.dumps(report, default=str))
    return 1 if report["failed"] else 0


def default_leagues() -> list[int]:
    for key in ("STATS_LEAGUES", "STATS_LEAGUE_IDS", "LEAGUE_IDS"):
        values = parse_csv_ints(os.environ.get(key))
        if values:
            return values
    path = Path("config/league_ids.txt")
    if path.exists():
        return parse_csv_ints(path.read_text(encoding="utf-8"))
    return []


def main() -> int:
    if any(arg.startswith("--postponement-") for arg in sys.argv[1:]):
        raise SystemExit("Revalidation is status-only; use python -m scripts.review_postponement_status")
    args = build_parser().parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    leagues = parse_csv_ints(args.leagues) if args.leagues else default_leagues()
    explicit_ids = parse_csv_ints(args.fixture_ids)
    if not leagues and not explicit_ids:
        raise SystemExit("No leagues or explicit fixture IDs selected")

    if acquire_process_lock() is None:
        LOG.info("Another stats reconciliation worker owns the shared SQLite spool; exiting")
        return 0
    conn = source_connection()
    ensure_ledger(conn)
    target_url = os.environ.get("SUPABASE_DB_URL_SESSION") or os.environ.get("SUPABASE_DB_URL")
    if not target_url:
        raise SystemExit("SUPABASE_DB_URL_SESSION or SUPABASE_DB_URL is required for delivery verification")
    season_ids = parse_csv_ints(args.season_ids)
    if explicit_ids:
        fixture_ids = explicit_ids
    else:
        # A season-scoped run is an intentional historical drain. Do not let
        # unrelated recent source fixtures consume the bounded batch before
        # the requested target-season queue gets a turn. The normal live run
        # (without --season-ids) continues to combine source and target lanes.
        selected = []
        if args.target_queue:
            selected.extend(candidate_target_fixture_ids(target_url, leagues, args.limit, args.force, season_ids or None))
        if not season_ids:
            selected.extend(candidate_fixture_ids(conn, leagues, args.hours_back, args.limit, args.force))
        fixture_ids = list(dict.fromkeys(selected))
        excluded = excluded_target_fixture_ids(target_url, fixture_ids)
        fixture_ids = [fixture_id for fixture_id in fixture_ids if fixture_id not in excluded][: max(args.limit, 0)]
    target_metadata = target_fixture_metadata(target_url, fixture_ids)
    report: dict[str, Any] = {
        "release_id": release_id(),
        "leagues": leagues,
        "fixture_ids": fixture_ids,
        "fixtures_selected": len(fixture_ids),
        "verified": [],
        "provider_sparse": [],
        "provider_pending": [],
        "provider_unavailable": [],
        "excluded": [],
        "failed": [],
        "status_sync_failures": [],
        "sla_breaches": [],
        "provider_calls": 0,
        "projection_rows": 0,
        "projection_seasons": [],
        "projection_failures": [],
    }
    if not fixture_ids:
        report["status"] = "idle"
        if args.report_json:
            Path(args.report_json).write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps(report))
        conn.close()
        return 0

    # Use an explicit SQLite engine so the sync session and the exporter read
    # the same source database even when JXD_DB_URL is configured for a
    # separate validation database.
    source_path = str(Path(SOURCE_DB).resolve())
    engine = source_engine(source_path)
    client = SportMonksClient()
    export_report_path = "/tmp/postmatch_fixture_detail_export_report.json"
    projection_seasons: set[tuple[int, int]] = set()

    for fixture_id in fixture_ids:
        source_meta_row = conn.execute(
            "select league_id, season_id, starting_at from fixtures where id = ?",
            (fixture_id,),
        ).fetchone()
        target_meta = target_metadata.get(fixture_id)
        league_id = _int(source_meta_row[0]) if source_meta_row else (target_meta[0] if target_meta else None)
        season_id = _int(source_meta_row[1]) if source_meta_row else (target_meta[1] if target_meta else None)
        starting_at = source_meta_row[2] if source_meta_row else (target_meta[2] if target_meta else None)
        prior = conn.execute(
            f"select provider_team_stat_count, provider_player_stat_count, last_normalized_hash, stable_fetch_count, provider_status, last_error "
            f"from {LEDGER_TABLE} where fixture_id = ?",
            (fixture_id,),
        ).fetchone()
        prior_team_count = int(prior[0] or 0) if prior else 0
        prior_player_count = int(prior[1] or 0) if prior else 0
        if target_meta:
            # A target-only fixture may have active facts from an earlier
            # pipeline even when its SQLite delivery ledger has no row. Use
            # the serving counts in the shrink guard so a sparse response
            # cannot delete richer facts on its first observation.
            prior_team_count = max(prior_team_count, target_meta[3])
            prior_player_count = max(prior_player_count, target_meta[4])
        prior_normalized_hash = str(prior[2]) if prior and prior[2] else None
        prior_stable_count = int(prior[3] or 0) if prior and str(prior[4] or "").upper() in FINISHED_STATUSES else 0
        reviewed = False
        attempt = ledger_attempt_start(conn, fixture_id, utc_now(), league_id, season_id)
        assessment: ProviderAssessment | None = None
        snapshot_id: int | None = None
        payload_hash: str | None = None
        normalized_hash: str | None = None
        try:
            payload = client.request(
                "GET",
                f"fixtures/{fixture_id}",
                params={
                    "include": ";".join(
                        [
                            "participants",
                            "scores",
                            "state",
                            "periods",
                            "events",
                            "statistics",
                            "statistics.type",
                            "lineups.details",
                            "lineups.position",
                            "lineups.detailedposition",
                            "lineups.player",
                        ]
                    )
                },
            )
            report["provider_calls"] += 1
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, dict) or not data:
                message = "SportMonks returned no fixture data"
                if attempt >= 3:
                    raise ProviderFixtureUnavailableError(message)
                raise RuntimeError(message)
            assessment = assess_provider_payload(data)
            payload_hash = provider_payload_hash(data)
            normalized_hash = normalized_provider_hash(data)
            snapshot_id = persist_provider_snapshot(
                target_url,
                fixture_id,
                league_id,
                season_id,
                data,
                assessment,
                payload_hash,
                normalized_hash,
            )
            stable_fetch_count = prior_stable_count + 1 if prior_normalized_hash == normalized_hash else 1
            if is_non_competitive_provider_assessment(assessment):
                reason = (
                    f"SportMonks marks fixture status {assessment.fixture_status}; "
                    "fixture is excluded from stats as non-competitive"
                )
                review_at = mark_provider_unavailable(
                    target_url,
                    conn,
                    fixture_id,
                    attempt,
                    reason,
                    exclusion_reason=reason,
                    evidence={"provider_status": assessment.fixture_status, "assessment": asdict(assessment)},
                    assessment=assessment,
                    reason_code="excluded",
                )
                report["excluded"].append({"fixture_id": fixture_id, "next_review_at": review_at, "reason": reason})
                if args.batch_projection and league_id is not None and season_id is not None:
                    projection_seasons.add((league_id, season_id))
                else:
                    try:
                        report["projection_rows"] += refresh_player_projection(target_url, fixture_id)
                    except Exception as projection_exc:
                        report["projection_failures"].append({"fixture_id": fixture_id, "error": str(projection_exc)[-4000:]})
                        report["failed"].append({"fixture_id": fixture_id, "stage": "projection", "error": str(projection_exc)[-4000:]})
                continue
            with closing(psycopg2.connect(target_url, connect_timeout=20)) as target_conn:
                reviewed = recheck_history(conn, target_conn, fixture_id, data, assessment, report)
                if reviewed:
                    continue
                accepted_baseline, hold = evaluate_accepted_key_loss(
                    conn, target_conn, fixture_id, data, assessment, attempt,
                )
            if hold is not None:
                next_at, reason = hold
                report["provider_pending"].append({"fixture_id": fixture_id, "next_attempt_at": next_at, "reason": reason})
                continue
            terminal_sparse = (
                stable_provider_sparse_assessment(assessment, stable_fetch_count) if not accepted_baseline else None
            )
            if terminal_sparse is not None:
                assessment = terminal_sparse
            elif not accepted_baseline and assessment.status == "provider_sparse":
                assessment = replace(
                    assessment,
                    status="provider_pending",
                    error="optional provider stat types are absent; awaiting stable confirmation",
                )
            if assessment.status == "provider_pending":
                now = utc_now()
                needs_stable_confirmation = (
                    stable_fetch_count < 2
                    and (
                        assessment.error == "optional provider stat types are absent; awaiting stable confirmation"
                        or (assessment.error or "").startswith(
                            "provider lineup/player identity detail incomplete"
                        )
                    )
                )
                next_at = (
                    stable_confirmation_time(now)
                    if needs_stable_confirmation
                    else backoff_time(attempt, now)
                )
                update_ledger(
                    conn,
                    fixture_id,
                    assessment.status,
                    attempt,
                    assessment,
                    error=assessment.error,
                    next_attempt_at=next_at,
                    payload_hash=payload_hash,
                    normalized_hash=normalized_hash,
                    stable_fetch_count=stable_fetch_count,
                )
                report["provider_pending"].append({"fixture_id": fixture_id, "next_attempt_at": next_at, "assessment": asdict(assessment)})
                started = parse_iso(starting_at)
                if started and utc_now() - started > timedelta(minutes=max(args.grace_minutes, 0)):
                    report["sla_breaches"].append({"fixture_id": fixture_id, "status": assessment.status, "started_at": starting_at})
                continue

            # Never replace a richer accepted snapshot with a first, changed
            # response that has fewer team/player facts. A repeated identical
            # payload confirms a provider correction or a durable sparse
            # response; only then may the active facts shrink. This applies to
            # provider-sparse payloads as well as complete payloads.
            candidate_shrank = (
                (prior_team_count > 0 and assessment.team_stat_count < prior_team_count)
                or (prior_player_count > 0 and assessment.player_stat_count < prior_player_count)
            )
            if (
                not accepted_baseline
                and not args.force
                and candidate_shrank
                and prior_normalized_hash != normalized_hash
                and stable_fetch_count < 2
            ):
                now = utc_now()
                next_at = stable_confirmation_time(now)
                message = (
                    "provider detail collection shrank "
                    f"(team_stats {prior_team_count}->{assessment.team_stat_count}, "
                    f"player_stats {prior_player_count}->{assessment.player_stat_count}); "
                    "awaiting one identical confirmation fetch"
                )
                update_ledger(
                    conn,
                    fixture_id,
                    "provider_pending",
                    attempt,
                    assessment,
                    error=message,
                    next_attempt_at=next_at,
                    payload_hash=payload_hash,
                    normalized_hash=normalized_hash,
                    stable_fetch_count=stable_fetch_count,
                )
                report["provider_pending"].append({"fixture_id": fixture_id, "next_attempt_at": next_at, "reason": message})
                continue

            source = store_provider_detail(engine, client, fixture_id, data, assessment)
            if assessment.status == "provider_sparse":
                retained_lock_marker = (
                    str(prior[5]) if prior and prior[5]
                    and prior_normalized_hash == normalized_hash
                    and str(prior[5]).startswith(EXPORT_LOCK_EARLY_RETRY_MARKER)
                    else None
                )
                update_ledger(conn, fixture_id, "running", attempt, assessment, source=source,
                              payload_hash=payload_hash, normalized_hash=normalized_hash,
                              stable_fetch_count=stable_fetch_count, error=retained_lock_marker)
                publish_delivery_status(target_url, conn, fixture_id)
            export_result = export_fixture(
                fixture_id,
                leagues,
                export_report_path,
                snapshot_id=snapshot_id,
            )
            if export_result.returncode != 0:
                message = (export_result.stderr or export_result.stdout or "export failed")[-4000:]
                prior_retry_used = (
                    prior_normalized_hash == normalized_hash
                    and bool(prior and str(prior[5] or "").startswith(EXPORT_LOCK_EARLY_RETRY_MARKER))
                )
                next_at, retry_used = export_lock_retry_decision(
                    fixture_id, attempt, utc_now(), message=message,
                    failure_class="exporter", stage="fixture_detail_publish",
                    assessment=assessment, stable_count=stable_fetch_count,
                    snapshot_id=snapshot_id, prior_retry_used=prior_retry_used,
                )
                error = (EXPORT_LOCK_EARLY_RETRY_MARKER + " " if retry_used else "") + message[-3500:]
                update_ledger(conn, fixture_id, "export_failed", attempt, assessment,
                              source=source, error=error, next_attempt_at=next_at)
                report["failed"].append({"fixture_id": fixture_id, "stage": "export", "error": message,
                                         "next_attempt_at": next_at, "early_retry_used": retry_used})
                continue

            target_conn = psycopg2.connect(target_url, connect_timeout=20)
            try:
                target = target_snapshot(target_conn, fixture_id)
            finally:
                target_conn.close()
            problems = compare_snapshots(source, target)
            if problems:
                message = "; ".join(problems)
                update_ledger(conn, fixture_id, "verification_failed", attempt, assessment, source=source, target=target, error=message, next_attempt_at=backoff_time(attempt, utc_now()))
                report["failed"].append({"fixture_id": fixture_id, "stage": "verification", "error": message})
                continue

            if args.batch_projection and league_id is not None and season_id is not None:
                projection_seasons.add((league_id, season_id))
            else:
                try:
                    report["projection_rows"] += refresh_player_projection(target_url, fixture_id)
                except Exception as projection_exc:
                    message = str(projection_exc)[-4000:]
                    update_ledger(
                        conn,
                        fixture_id,
                        "projection_failed",
                        attempt,
                        assessment,
                        source=source,
                        target=target,
                        error=message,
                        next_attempt_at=backoff_time(attempt, utc_now()),
                    )
                    report["projection_failures"].append({"fixture_id": fixture_id, "error": message})
                    report["failed"].append({"fixture_id": fixture_id, "stage": "projection", "error": message})
                    continue

            if snapshot_id is None:
                raise RuntimeError(f"No provider snapshot ID for accepted fixture {fixture_id}")
            activate_provider_snapshot(target_url, fixture_id, snapshot_id)
            final_status = "provider_sparse" if assessment.status == "provider_sparse" else "verified"
            next_revalidation_at = revalidation_time(
                starting_at,
                utc_now(),
            )
            update_ledger(
                conn,
                fixture_id,
                final_status,
                attempt,
                assessment,
                source=source,
                target=target,
                next_attempt_at=None,
                successful=True,
                payload_hash=payload_hash,
                normalized_hash=normalized_hash,
                accepted_snapshot_id=snapshot_id,
                stable_fetch_count=stable_fetch_count,
                next_revalidation_at=next_revalidation_at,
            )
            if final_status == "provider_sparse":
                report["provider_sparse"].append({"fixture_id": fixture_id, "assessment": asdict(assessment), "next_revalidation_at": next_revalidation_at})
            else:
                report["verified"].append({"fixture_id": fixture_id, "assessment": asdict(assessment), "next_revalidation_at": next_revalidation_at})
        except ProviderFixtureUnavailableError as exc:
            message = str(exc)[-4000:]
            with closing(psycopg2.connect(target_url, connect_timeout=20)) as target_conn:
                _, hold = evaluate_accepted_key_loss(conn, target_conn, fixture_id, None, None, attempt)
            if hold is not None:
                next_at, reason = hold
                report["provider_pending"].append({"fixture_id": fixture_id, "next_attempt_at": next_at, "reason": reason})
                continue
            review_at = mark_provider_unavailable(target_url, conn, fixture_id, attempt, message)
            report["provider_unavailable"].append({"fixture_id": fixture_id, "next_review_at": review_at, "reason": message})
            LOG.warning("Provider returned no fixture for %s; quarantined until %s", fixture_id, review_at)
        except ProviderDetailIncompleteError as exc:
            message = str(exc)[-4000:]
            next_at = backoff_time(attempt, utc_now())
            update_ledger(
                conn,
                fixture_id,
                "provider_pending",
                attempt,
                assessment,
                error=message,
                next_attempt_at=next_at,
                payload_hash=payload_hash,
                normalized_hash=normalized_hash,
            )
            report["provider_pending"].append({"fixture_id": fixture_id, "next_attempt_at": next_at, "reason": message})
            LOG.warning("Provider detail incomplete for %s; retaining it in pending state", fixture_id)
        except Exception as exc:  # provider and storage errors are retried by the ledger
            message = str(exc)[-4000:]
            update_ledger(conn, fixture_id, "failed", attempt, assessment, error=message, next_attempt_at=backoff_time(attempt, utc_now()))
            report["failed"].append({"fixture_id": fixture_id, "stage": "fetch_or_store", "error": message})
            LOG.exception("Fixture detail delivery failed for %s", fixture_id)
        finally:
            try:
                if not reviewed:
                    publish_delivery_status(target_url, conn, fixture_id)
            except Exception as status_exc:
                message = f"delivery status projection failed: {status_exc}"[-4000:]
                report["status_sync_failures"].append({"fixture_id": fixture_id, "error": message})
                if not any(item.get("fixture_id") == fixture_id for item in report["failed"]):
                    report["failed"].append({"fixture_id": fixture_id, "stage": "status_projection", "error": message})
                try:
                    update_ledger(
                        conn,
                        fixture_id,
                        "failed",
                        attempt,
                        assessment,
                        error=message,
                        next_attempt_at=backoff_time(attempt, utc_now()),
                    )
                except Exception:
                    LOG.exception("Could not record status projection failure for %s", fixture_id)
                LOG.exception("Delivery status projection failed for %s", fixture_id)

    if args.batch_projection:
        report["projection_seasons"] = [
            {"league_id": league_id, "season_id": season_id}
            for league_id, season_id in sorted(projection_seasons)
        ]
        for league_id, season_id in sorted(projection_seasons):
            try:
                report["projection_rows"] += refresh_player_projection_season(target_url, league_id, season_id)
            except Exception as projection_exc:
                message = str(projection_exc)[-4000:]
                failure = {"league_id": league_id, "season_id": season_id, "error": message}
                report["projection_failures"].append(failure)
                report["failed"].append({**failure, "stage": "batch_projection"})

    report["status"] = "failed" if report["failed"] else "success"
    if report["sla_breaches"] and not args.no_fail_on_sla_breach:
        report["status"] = "sla_breach"
    if args.report_json:
        path = Path(args.report_json)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps(report, default=str))
    conn.close()
    engine.dispose()
    return 1 if report["status"] in {"failed", "sla_breach"} else 0


if __name__ == "__main__":
    raise SystemExit(main())
