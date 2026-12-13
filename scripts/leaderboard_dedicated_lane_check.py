#!/usr/bin/env python3
"""Read-only database admission and post-run checks for the dedicated lane."""

from __future__ import annotations

import argparse
import datetime as dt
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import stat
import sys
from urllib.parse import urlparse

import psycopg2
from psycopg2.extras import RealDictCursor


P95 = "source_ingestion_processing_p95_regressed_gt_10pct"
RETIRED_ROLLING_TEMP_FAILURE = (
    "leaderboard shadow resource guard paused processing: rolling_temp_bytes_limit"
)
SOURCE_EVIDENCE_FAILURE = (
    "leaderboard shadow resource guard paused processing: "
    "source_ingestion_execution_evidence_missing_stale_or_undersampled"
)
GUARD_LOCK_TIMEOUT = re.compile(
    r'\Acanceling statement due to lock timeout\n'
    r'CONTEXT:  while locking tuple \([0-9]+,[0-9]+\) in relation "pipeline_state"\n'
    r'SQL statement "SELECT \*\s+FROM leaderboard_shadow_v1\.pipeline_state\s+'
    r'WHERE singleton\s+FOR UPDATE"\n'
    r'PL/pgSQL function leaderboard_shadow_v1\.enforce_resource_guard\(boolean\) '
    r'line [0-9]+ at SQL statement\n'
    r'PL/pgSQL function leaderboard_shadow_v1\.enforce_dedicated_lane_resource_guard_v1\(boolean\) '
    r'line [0-9]+ at assignment\n?\Z'
)
MIB = 1024 * 1024
# The provider advances this disk observation about every six minutes.  The
# two-minute host poll and one-minute lane cron can meet at the exact four-
# minute boundary after source reconciliation releases the database lane.
# Keep a 30-second scheduling margin while still leaving 30 seconds before
# refresh_external_resource_evidence_v2's unchanged five-minute hard limit.
MAX_RESOURCE_EVIDENCE_AGE_SECONDS = 4 * 60 + 30
# The SQL refresh uses a strict 15-minute admission TTL. Leave 30 seconds
# for the wrapper to start the worker after its read-only preflight.
MAX_SOURCE_ADMISSION_AGE_SECONDS = 14 * 60 + 30
MAX_RUN_DURATION_SECONDS = 185
MAX_RUN_WAL_BYTES = 128 * MIB
# A database-window fallback includes WAL from unrelated sessions. Keep the
# exact-statement stop at 128 MiB, but allow one bounded shared window up to
# 256 MiB. The rolling 5 GiB WAL guard still applies to every lane run.
MAX_DATABASE_WINDOW_WAL_BYTES = 256 * MIB
# Exact statement attribution can use the tight steady-state ceiling. The
# database-window fallback is deliberately shared: it includes temporary I/O
# from every database session during the worker window, not just this lane.
# Keep that conservative fallback bounded by the already reviewed recovery
# ceiling, but do not quarantine a successful run merely because unrelated
# foreground traffic contributed more than the exact-attribution allowance.
MAX_RUN_TEMP_BYTES = 128 * MIB
MAX_DATABASE_WINDOW_TEMP_BYTES = 384 * MIB
# Recovery acknowledges work that is already durably committed; it never
# reopens or repeats that work. Its ceiling matches the bounded shared-window
# fallback while remaining separate from the tighter exact-attribution stop.
MAX_RECOVERY_TEMP_BYTES = 384 * MIB
SUCCESS_ACCOUNTING_MODES = frozenset({"statement_exact", "database_window"})


def safe(value):
    if isinstance(value, dict):
        return {key: safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [safe(item) for item in value]
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    return value


def validate_resource_evidence(
    path: Path, now: dt.datetime | None = None,
) -> dict:
    """Reject stale disk evidence before the wrapper creates its quarantine."""
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, encoding="utf-8") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_mode & 0o077:
            raise RuntimeError("disk resource evidence file is untrusted")
        evidence = json.load(source)
    if set(evidence) != {"disk_available_bytes", "observed_at"}:
        raise RuntimeError("disk resource evidence has unexpected or missing fields")
    if type(evidence["disk_available_bytes"]) is not int or evidence["disk_available_bytes"] <= 0:
        raise RuntimeError("disk resource evidence has an invalid capacity")
    observed = dt.datetime.fromisoformat(str(evidence["observed_at"]).replace("Z", "+00:00"))
    if observed.tzinfo is None:
        raise RuntimeError("disk resource evidence timestamp has no timezone")
    age = ((now or dt.datetime.now(dt.timezone.utc)) - observed).total_seconds()
    if not 0 <= age <= MAX_RESOURCE_EVIDENCE_AGE_SECONDS:
        raise RuntimeError("disk resource evidence is not fresh enough to start the lane")
    return evidence


def database_snapshot(connection) -> dict:
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute("select public.player_leaderboard_shadow_status_v2() payload")
        status = cursor.fetchone()["payload"]
        cursor.execute("""
            select current_database() database_name,current_user database_user,
                   inet_server_addr() is not null network_connection,
                   current_setting('max_connections')::int max_connections,
                   (select count(*) from pg_stat_activity) total_connections,
                   (select count(*) from pg_stat_activity where state='active') active_connections,
                   (select count(*) from pg_stat_activity where state like 'idle in transaction%') idle_in_transaction,
                   (select count(*) from pg_stat_activity where wait_event_type='Lock') lock_waiters,
                   (select count(*) from leaderboard_shadow_v1.worker_runs where finished_at is null) open_runs,
                   (select count(*) from leaderboard_shadow_v1.worker_runs
                    where resource_start_wal_lsn is not null and resource_window_finished_at is null) open_windows,
                   (select count(*) from leaderboard_trial_v1.reservations where settled_at is null) open_trial_reservations,
                   (select count(*) from leaderboard_rolling_v1.reservations where settled_at is null) open_rolling_reservations
        """)
        database = dict(cursor.fetchone())
        cursor.execute("""
            select latest_status,latest_release_id,release_id,latest_work_units,work_units,
                   sample_count,latest_observed_at,processing_p95_ms
            from operations.pipeline_stats_reconciliation_performance_v1
        """)
        source = dict(cursor.fetchone())
        cursor.execute("""
            select state.source_trial_release_id,state.source_trial_expires_at,
                   state.last_resource_check_at,
                   exists (
                     select 1 from leaderboard_shadow_v1.source_trial_handoffs handoff
                     where handoff.new_trial_release_id=state.source_trial_release_id
                       and handoff.new_trial_started_at=state.source_trial_started_at
                       and handoff.rolled_back_at is null
                   ) as emergency_handoff_active
            from leaderboard_shadow_v1.pipeline_state state where singleton
        """)
        trial = dict(cursor.fetchone())
    return {"status": status, "database": database, "source": source, "trial": trial}


def validate_before(
    snapshot: dict, release_sha: str, previous_release_sha: str | None = None,
) -> dict:
    status = snapshot["status"]
    database = snapshot["database"]
    source = snapshot["source"]
    trial = snapshot.get("trial") or {}
    now = dt.datetime.now(dt.timezone.utc)
    source_observed_at = source.get("latest_observed_at")
    source_age = ((now - source_observed_at).total_seconds()
                  if source_observed_at is not None else None)
    guard = status.get("resource_guard", {})
    breaches = guard.get("breaches")
    green = (
        guard.get("ok") is True
        and breaches == []
        and status.get("resource_paused") is False
        and status.get("resource_pause_reason") is None
    )
    p95_yellow = (
        guard.get("ok") is False
        and breaches == [P95]
        and status.get("resource_paused") is True
        and status.get("resource_pause_reason") == P95
    )
    if status.get("release_sha") not in {release_sha, previous_release_sha}:
        raise RuntimeError("worker release differs from the dedicated-lane pin")
    if not (
        status.get("worker_enabled") is True
        and status.get("capture_enabled") is True
        and status.get("backfill_enabled") is False
        and (green or p95_yellow)
    ):
        raise RuntimeError("pipeline state is outside the green-or-p95 lane envelope")
    trial_release = trial.get("source_trial_release_id")
    source_release = source.get("latest_release_id")
    if trial_release is not None:
        if not isinstance(trial_release, str) or not re.fullmatch(r"[0-9a-f]{12}", trial_release):
            raise RuntimeError("registered source trial has an invalid release")
        if trial.get("emergency_handoff_active") and (
            trial.get("source_trial_expires_at") is None
            or trial["source_trial_expires_at"] <= now
        ):
            raise RuntimeError("emergency source trial has expired")
        if source_release not in {guard.get("source_ingestion_release_id"), trial_release}:
            raise RuntimeError("latest source cycle has an unregistered release")
    elif source.get("latest_status") != "success" or source_release != guard.get("source_ingestion_release_id"):
        raise RuntimeError("latest source cycle is not a successful matching release")
    if source_age is not None and source_age < 0:
        raise RuntimeError("latest source cycle is in the future")
    if trial_release is None and (source_age is None or source_age > MAX_SOURCE_ADMISSION_AGE_SECONDS):
        raise RuntimeError("latest source cycle is stale for worker admission")
    if (database["database_name"], database["database_user"], database["network_connection"]) != (
        "postgres", "postgres", True,
    ):
        raise RuntimeError("database identity changed")
    if database["total_connections"] > int(database["max_connections"] * .90):
        raise RuntimeError("database connection admission exceeded 90 percent")
    admission_warnings = []
    if trial_release is not None:
        admission_warnings.append("source_trial_active")
        if (source.get("latest_status") != "success" or source_age is None
                or source_age > MAX_SOURCE_ADMISSION_AGE_SECONDS):
            admission_warnings.append("source_trial_source_unhealthy")
        if trial.get("source_trial_expires_at") is None or trial["source_trial_expires_at"] <= now:
            admission_warnings.append("source_trial_overdue")
    if database["total_connections"] > int(database["max_connections"] * .75):
        admission_warnings.append("database_connections_above_75_percent")
    if database["active_connections"] > 10:
        admission_warnings.append("active_database_sessions_above_10")
    for field in ("idle_in_transaction", "lock_waiters", "open_runs", "open_windows",
                  "open_trial_reservations", "open_rolling_reservations"):
        if database[field] != 0:
            raise RuntimeError(f"database admission found nonzero {field}")
    return {
        "ok": True,
        "mode": "before",
        "resource_envelope": "green" if green else "source_p95_yellow",
        "admission_warnings": admission_warnings,
        "source_age_seconds": round(source_age, 3) if source_age is not None else None,
        **snapshot,
    }


def validate_after(
    snapshot: dict, connection, release_sha: str, run_id: int,
    *, max_temp_bytes: int | None = None,
    allowed_failure_summaries: tuple[str, ...] = (),
    allow_guard_lock_timeout: bool = False,
) -> dict:
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute("""
            select run_id,release_sha,started_at,finished_at,claimed_count,succeeded_count,
                   failed_count,wal_bytes,resource_temp_bytes,resource_accounting_mode,
                   resource_window_finished_at,failure_summary
            from leaderboard_shadow_v1.worker_runs where run_id=%s
        """, (run_id,))
        run = cursor.fetchone()
    if not run or run["release_sha"] != release_sha:
        raise RuntimeError("dedicated-lane run identity changed")
    if run["finished_at"] is None or run["resource_window_finished_at"] is None:
        raise RuntimeError("dedicated-lane run or resource window is open")
    duration = (run["finished_at"] - run["started_at"]).total_seconds()
    if duration > MAX_RUN_DURATION_SECONDS:
        raise RuntimeError("dedicated-lane run exceeded its bounded duration")
    guard_lock_failure = (
        allow_guard_lock_timeout
        and isinstance(run["failure_summary"], str)
        and GUARD_LOCK_TIMEOUT.fullmatch(run["failure_summary"]) is not None
    )
    if guard_lock_failure:
        # A failed worker uses a conservative database-wide fallback. Its
        # persisted measurements must exist; the ordinary `or 0` compatibility
        # path must not turn missing evidence into a recoverable run.
        for field in ("wal_bytes", "resource_temp_bytes"):
            measured = run[field]
            if (isinstance(measured, bool)
                    or not isinstance(measured, (int, Decimal))
                    or isinstance(measured, Decimal) and not measured.is_finite()
                    or measured < 0):
                raise RuntimeError("guard-lock recovery lacks measured WAL or temp bytes")
    allowed_failure = (
        run["failed_count"] == 1
        and (run["failure_summary"] in allowed_failure_summaries or guard_lock_failure)
    )
    if (run["failed_count"] != 0 or run["failure_summary"] is not None) and not allowed_failure:
        raise RuntimeError("dedicated-lane run recorded a failure")
    if run["claimed_count"] != run["succeeded_count"]:
        raise RuntimeError("dedicated-lane run did not acknowledge every claimed item")
    if (run["resource_accounting_mode"] not in SUCCESS_ACCOUNTING_MODES
            and not (guard_lock_failure and run["resource_accounting_mode"] == "database_window_fallback")):
        raise RuntimeError("dedicated-lane run used unapproved resource accounting")
    effective_temp_limit = (
        max_temp_bytes
        if max_temp_bytes is not None
        else MAX_RUN_TEMP_BYTES
        if run["resource_accounting_mode"] == "statement_exact"
        else MAX_DATABASE_WINDOW_TEMP_BYTES
    )
    effective_wal_limit = (
        MAX_RUN_WAL_BYTES
        if run["resource_accounting_mode"] == "statement_exact"
        else MAX_DATABASE_WINDOW_WAL_BYTES
    )
    shared_zero_claim_database_window = (
        run["resource_accounting_mode"] == "database_window"
        and run["claimed_count"] == 0
        and run["succeeded_count"] == 0
        and run["failed_count"] == 0
        and run["failure_summary"] is None
    )
    # A database-window fallback includes unrelated sessions' WAL as well as
    # temporary I/O. A completed run with no claimed work cannot safely be
    # charged for either shared counter; the rolling database guard remains
    # authoritative. Exact statement accounting and claimed runs keep both
    # per-run stops.
    wal_limit_enforced = not shared_zero_claim_database_window
    temp_limit_enforced = not shared_zero_claim_database_window
    if ((wal_limit_enforced and int(run["wal_bytes"] or 0) > effective_wal_limit)
            or (temp_limit_enforced
                and int(run["resource_temp_bytes"] or 0) > effective_temp_limit)):
        raise RuntimeError("dedicated-lane run exceeded its per-run WAL or temp stop")
    database = snapshot["database"]
    if database["open_runs"] or database["open_windows"]:
        raise RuntimeError("dedicated-lane post-check found an open run")
    return {
        "ok": True,
        "mode": "after",
        "run": dict(run),
        "duration_seconds": duration,
        "per_run_limits": {
            "wal_bytes": effective_wal_limit,
            "wal_enforced": wal_limit_enforced,
            "temp_bytes": effective_temp_limit,
            "temp_enforced": temp_limit_enforced,
        },
        "shared_database_temp_unattributed": shared_zero_claim_database_window,
        "shared_database_wal_unattributed": shared_zero_claim_database_window,
        "acknowledged_failure": run["failure_summary"] if allowed_failure else None,
        **snapshot,
    }


def validate_recovery(
    snapshot: dict, connection, release_sha: str, run_id: int, receipt_id: str,
    previous_release_sha: str | None = None,
) -> dict:
    """Prove a completed run can be acknowledged without reopening work."""
    match = re.fullmatch(r"(\d{8}T\d{6}Z)-[0-9a-f]{16}", receipt_id)
    if not match:
        raise RuntimeError("dedicated-lane recovery requires a valid receipt identity")
    receipt_started_at = dt.datetime.strptime(
        match.group(1), "%Y%m%dT%H%M%SZ"
    ).replace(tzinfo=dt.timezone.utc)
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(
            "select release_sha from leaderboard_shadow_v1.worker_runs where run_id=%s",
            (run_id,),
        )
        identity = cursor.fetchone()
    if not identity or identity["release_sha"] not in {release_sha, previous_release_sha}:
        raise RuntimeError("dedicated-lane recovery release is outside the exact transition pair")
    run_release_sha = identity["release_sha"]
    result = validate_after(
        snapshot, connection, run_release_sha, run_id,
        max_temp_bytes=MAX_RECOVERY_TEMP_BYTES,
        allowed_failure_summaries=(
            RETIRED_ROLLING_TEMP_FAILURE,
            SOURCE_EVIDENCE_FAILURE,
        ),
        allow_guard_lock_timeout=True,
    )
    if (isinstance(result["acknowledged_failure"], str)
            and GUARD_LOCK_TIMEOUT.fullmatch(result["acknowledged_failure"]) is not None):
        checked_at = (snapshot.get("trial") or {}).get("last_resource_check_at")
        if not isinstance(checked_at, dt.datetime) or checked_at <= result["run"]["finished_at"]:
            raise RuntimeError("guard-lock recovery requires a later resource check")
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute("""
            select run_id,release_sha,started_at
            from leaderboard_shadow_v1.worker_runs
            where release_sha=%s
              and started_at >= %s - interval '1 second'
              and started_at <= %s + interval '30 seconds'
            order by started_at,run_id
        """, (run_release_sha, receipt_started_at, receipt_started_at))
        candidates = list(cursor.fetchall())
    if len(candidates) != 1 or candidates[0]["run_id"] != run_id:
        raise RuntimeError("receipt is not uniquely bound to the requested worker run")
    database = snapshot["database"]
    status = snapshot["status"]
    for field in ("open_runs", "open_windows", "open_trial_reservations", "open_rolling_reservations"):
        if database[field] != 0:
            raise RuntimeError(f"dedicated-lane recovery found nonzero {field}")
    guard = status.get("resource_guard", {})
    if not (
        guard.get("ok") is True
        and guard.get("breaches") == []
        and status.get("resource_paused") is False
        and status.get("resource_pause_reason") is None
    ):
        raise RuntimeError("dedicated-lane recovery requires a later green database interval")
    result["mode"] = "recover"
    result["receipt_binding"] = {
        "exact": True,
        "receipt_id": receipt_id,
        "run_id": run_id,
        "receipt_started_at": receipt_started_at,
        "run_started_at": candidates[0]["started_at"],
        "release_sha": run_release_sha,
    }
    return result


def discover_recovery_run(
    connection, release_sha: str, receipt_id: str,
    previous_release_sha: str | None = None,
) -> int | None:
    """Bind one retained receipt to a durable run, or prove none was admitted."""
    match = re.fullmatch(r"(\d{8}T\d{6}Z)-[0-9a-f]{16}", receipt_id)
    if not match:
        raise RuntimeError("automatic recovery requires a valid receipt identity")
    started_at = dt.datetime.strptime(match.group(1), "%Y%m%dT%H%M%SZ").replace(
        tzinfo=dt.timezone.utc,
    )
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute("""
            select run_id,release_sha
            from leaderboard_shadow_v1.worker_runs
            where started_at >= %s - interval '1 second'
              and started_at <= clock_timestamp()
            order by started_at,run_id
        """, (started_at,))
        candidates = list(cursor.fetchall())
    if not candidates:
        return None
    if len(candidates) != 1 or candidates[0]["release_sha"] not in {
        release_sha, previous_release_sha,
    }:
        raise RuntimeError("retained receipt does not uniquely match a reviewed worker run")
    return int(candidates[0]["run_id"])


def validate_not_admitted(snapshot: dict, receipt_id: str) -> dict:
    """A marker with no database run has no work or resource window to settle."""
    database = snapshot["database"]
    if (database["database_name"],database["database_user"],
            database["network_connection"]) != ("postgres","postgres",True):
        raise RuntimeError("pre-admission recovery database identity changed")
    for field in (
        "open_runs", "open_windows", "open_trial_reservations",
        "open_rolling_reservations",
    ):
        if database[field] != 0:
            raise RuntimeError(f"pre-admission recovery found nonzero {field}")
    return {
        "ok": True,
        "mode": "recover-empty",
        "receipt_binding": {"exact": True, "receipt_id": receipt_id, "run_id": None},
        "database": database,
    }


def validate_project_binding(dsn: str, api_url: str) -> None:
    """Do not clear a local fence against a different hosted project."""
    api = urlparse(api_url)
    database = urlparse(dsn)
    project_ref = (api.hostname or "").split(".")[0]
    if not (
        re.fullmatch(r"[a-z0-9]{20}", project_ref)
        and (project_ref in (database.hostname or "")
             or project_ref in (database.username or ""))
    ):
        raise RuntimeError("dedicated-lane database project binding changed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("before", "after", "recover", "recover-auto"))
    parser.add_argument("--run-id", type=int)
    parser.add_argument("--receipt-id")
    args = parser.parse_args()
    if (args.mode in {"after", "recover"}) != (args.run_id is not None):
        parser.error("after/recover modes require --run-id and other modes reject it")
    if (args.mode in {"recover", "recover-auto"}) != (args.receipt_id is not None):
        parser.error("recovery modes require --receipt-id and other modes reject it")
    release_sha = os.environ.get("LEADERBOARD_SHADOW_RELEASE_SHA", "")
    previous_release_sha = os.environ.get("LEADERBOARD_DEDICATED_LANE_PREVIOUS_RELEASE_SHA")
    if not re.fullmatch(r"[0-9a-f]{40}", release_sha):
        raise RuntimeError("reviewed leaderboard release SHA is required")
    if previous_release_sha is not None and not re.fullmatch(r"[0-9a-f]{40}", previous_release_sha):
        raise RuntimeError("previous leaderboard release SHA is invalid")
    dsn = os.environ.get("SUPABASE_DB_URL_SESSION") or os.environ.get("SUPABASE_DB_URL")
    if not dsn:
        raise RuntimeError("database URL is required")
    if args.mode in {"recover", "recover-auto"}:
        validate_project_binding(dsn, os.environ.get("SUPABASE_URL", ""))
    if args.mode in {"before", "recover"}:
        resource_evidence = os.environ.get("LEADERBOARD_SHADOW_RESOURCE_EVIDENCE_FILE", "")
        if not resource_evidence:
            raise RuntimeError("disk resource evidence path is required")
        validate_resource_evidence(Path(resource_evidence))
    with psycopg2.connect(
        dsn, connect_timeout=5,
        options="-c statement_timeout=5000 -c lock_timeout=1000 -c default_transaction_read_only=on",
        application_name="oddssearch-leaderboard-dedicated-lane-check",
    ) as connection:
        snapshot = database_snapshot(connection)
        if args.mode == "recover-auto":
            args.run_id = discover_recovery_run(
                connection, release_sha, args.receipt_id, previous_release_sha,
            )
            if args.run_id is not None:
                resource_evidence = os.environ.get("LEADERBOARD_SHADOW_RESOURCE_EVIDENCE_FILE", "")
                if not resource_evidence:
                    raise RuntimeError("disk resource evidence path is required")
                validate_resource_evidence(Path(resource_evidence))
        result = (
            validate_before(snapshot, release_sha, previous_release_sha)
            if args.mode == "before"
            else validate_recovery(
                snapshot, connection, release_sha, args.run_id, args.receipt_id,
                previous_release_sha,
            )
            if args.mode in {"recover", "recover-auto"}
            and args.run_id is not None
            else validate_not_admitted(snapshot, args.receipt_id)
            if args.mode == "recover-auto"
            else validate_after(snapshot, connection, release_sha, args.run_id)
        )
    print(json.dumps(safe(result), sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(json.dumps({"ok": False, "reason": str(error)[:300]}, sort_keys=True))
        sys.exit(75)
