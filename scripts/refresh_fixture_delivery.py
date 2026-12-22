#!/usr/bin/env python3
"""Refresh the persistent Fixtures Data Delivery v2 read models.

This job deliberately runs after the source/odds sync on the VPS.  It reads
the authoritative Supabase source tables, calculates the exact fixture-card
metrics once, and publishes idempotent delivery rows.  The web application
never performs these historical scans during a request.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
from uuid import uuid4
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Iterable
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extensions import parse_dsn
from psycopg2.extras import Json, execute_values
from scripts.fixture_placeholder_policy import expected_unresolved_placeholder
from scripts.fixture_odds_receipts import record_receipt, require_matching_receipt
from scripts.fixture_source_generation import REVISION_JOB_ID, instant


LOG = logging.getLogger("refresh_fixture_delivery")
UTC = timezone.utc
LONDON = ZoneInfo("Europe/London")
EXCLUDED_CUPS = {24, 27, 109, 307, 390, 570}
HIDDEN_STATUSES = {
    "POST",
    "POSTP",
    "POSTPONED",
    "CANCL",
    "CANCELLED",
    "CANCELED",
    "ABANDONED",
    "SUSPENDED",
    "INTERRUPTED",
}
FINISHED_STATUSES = {"FT", "AET", "PEN", "FT_PEN"}
HISTORICAL_SCORE_STATUSES = {"AU", "AWAITING_UPDATES", "AWAR", "AWARDED"}
ACTIVE_BOOKMAKERS = {2, 4, 5, 8}
MONEYLINE_MARKETS = {
    "moneyline",
    "match_result",
    "match_winner",
    "match_winner_90",
    "match_winner_90_min",
    "full_time_result",
    "full_time_result_90",
    "1x2",
    "home_draw_away",
    "h2h",
}
MIN_FORM_SAMPLE = 5
SEMANTIC_FINGERPRINT_VERSION = 1
PROJECTION_ALGORITHM_VERSION = "fixture-delivery-v7-strict-prematch"
SCHEDULE_QUALITY_VERSION = 1
SCHEDULE_QUALITY_POLICY_VERSION = "schedule-identity-v2"
# A single unresolved fixture is allowed in a small scope. Larger losses must
# satisfy both bounds; these limits never excuse an unexplained disappearance.
MAX_SCHEDULE_QUARANTINED_ROWS = 5
MAX_SCHEDULE_QUARANTINED_FRACTION = 0.01
MAX_UNRESOLVED_PLACEHOLDERS_PER_SCOPE = 32
MAX_UNRESOLVED_PLACEHOLDERS_TOTAL = 96
METRIC_WINDOWS = tuple(range(5, 16))
METRIC_MODES = ("overall", "venue")
METRIC_SEASON_SCOPES = ("all", "current")
DEFAULT_FIXTURE_SOURCE_JOB_ID = "run_p3_fixture_core_export"
DEFAULT_FIXTURE_SOURCE_MAX_AGE_MINUTES = 540
RECOVERABLE_COMPONENT_SQLSTATES = {
    "57014": "query_timeout", "55P03": "lock_timeout", "40P01": "deadlock",
}

SCHEDULE_SEMANTIC_FIELDS = (
    "id",
    "provider_placeholder",
    "provider_participant_placeholder",
    "starting_at",
    "status",
    "status_code",
    "league_id",
    "season_id",
    "home_team_id",
    "away_team_id",
    "home_score",
    "away_score",
    "home_ht_score",
    "away_ht_score",
    "league_name",
    "league_logo",
    "home_team_name",
    "home_team_short_code",
    "home_team_image_path",
    "away_team_name",
    "away_team_short_code",
    "away_team_image_path",
)
COMPLETED_SEMANTIC_FIELDS = (
    "id",
    "starting_at",
    "status",
    "status_code",
    "league_id",
    "season_id",
    "home_team_id",
    "away_team_id",
    "home_score",
    "away_score",
    "home_ht_score",
    "away_ht_score",
)


def as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def canonical_semantic_value(value: Any) -> Any:
    if isinstance(value, datetime):
        aware = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return aware.astimezone(UTC).isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {
            str(key): canonical_semantic_value(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        }
    if isinstance(value, (list, tuple)):
        return [canonical_semantic_value(item) for item in value]
    if isinstance(value, set):
        return [canonical_semantic_value(item) for item in sorted(value, key=str)]
    return value


def semantic_projection_fingerprint(
    schedule: list[dict[str, Any]],
    completed: list[dict[str, Any]],
    start: date,
    end: date,
    leagues: list[int],
    *,
    algorithm_version: str = PROJECTION_ALGORITHM_VERSION,
    schedule_quality: dict[str, Any] | None = None,
    metrics_history_state: str = "ready",
) -> dict[str, Any]:
    """Hash every stable input that can affect schedule or fixture metrics."""
    payload = {
        "fingerprint_version": SEMANTIC_FINGERPRINT_VERSION,
        "algorithm_version": algorithm_version,
        "scope": {
            "start_date": start,
            "end_date": end,
            "leagues": leagues,
            "excluded_cups": sorted(EXCLUDED_CUPS),
            "hidden_statuses": sorted(HIDDEN_STATUSES),
            "finished_statuses": sorted(FINISHED_STATUSES),
            "historical_score_statuses": sorted(HISTORICAL_SCORE_STATUSES),
            "historical_score_grace_hours": 48,
            "metric_windows": METRIC_WINDOWS,
            "metric_modes": METRIC_MODES,
            "metric_season_scopes": METRIC_SEASON_SCOPES,
            "min_form_sample": MIN_FORM_SAMPLE,
        },
        "schedule": [
            {field: row.get(field) for field in SCHEDULE_SEMANTIC_FIELDS}
            for row in schedule
        ],
        "completed": [
            {field: row.get(field) for field in COMPLETED_SEMANTIC_FIELDS}
            for row in completed
        ],
    }
    if schedule_quality is not None:
        payload["schedule_quality"] = schedule_quality
    payload["metrics_history_state"] = metrics_history_state
    canonical = json.dumps(
        canonical_semantic_value(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    return {
        "version": SEMANTIC_FINGERPRINT_VERSION,
        "algorithm_version": algorithm_version,
        "sha256": hashlib.sha256(canonical).hexdigest(),
        "schedule_rows": len(schedule),
        "completed_rows": len(completed),
        "requested_start": start.isoformat(),
        "requested_end": end.isoformat(),
    }


def optional_component_operation(cur, component: str, operation, *, enabled: bool):
    """Rollback only classified transient SQL failures, including partial writes."""
    if not enabled:
        return operation(), None
    if component not in {"metrics_history", "metrics", "odds"}:
        raise ValueError("only optional fixture components may use a savepoint")
    savepoint = "fixture_optional_" + component
    cur.execute(f"savepoint {savepoint}")
    cur.execute("select current_setting('statement_timeout'), current_setting('lock_timeout')")
    previous_statement_timeout, previous_lock_timeout = cur.fetchone()
    statement_ms = min(max(int(os.environ.get("FIXTURE_DELIVERY_OPTIONAL_STATEMENT_TIMEOUT_MS", "30000")), 1), 300000)
    lock_ms = min(max(int(os.environ.get("FIXTURE_DELIVERY_OPTIONAL_LOCK_TIMEOUT_MS", "5000")), 1), statement_ms)
    cur.execute("select set_config('statement_timeout', %s, true), set_config('lock_timeout', %s, true)",
                (f"{statement_ms}ms", f"{lock_ms}ms"))
    try:
        result = operation()
    except Exception as error:
        sqlstate = getattr(error, "pgcode", None)
        reason = RECOVERABLE_COMPONENT_SQLSTATES.get(sqlstate)
        if reason is None:
            raise
        cur.execute(f"rollback to savepoint {savepoint}")
        cur.execute(f"release savepoint {savepoint}")
        return None, {
            "component_state": "unavailable", "reason_code": reason,
            "sqlstate": sqlstate, "error_message": str(error)[:2000],
            "error_class": type(error).__name__,
        }
    cur.execute("select set_config('statement_timeout', %s, true), set_config('lock_timeout', %s, true)",
                (previous_statement_timeout, previous_lock_timeout))
    cur.execute(f"release savepoint {savepoint}")
    return result, None


def component_manifest(counts: dict[str, int], unavailable: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    unavailable = unavailable or {}
    manifest: dict[str, Any] = {"version": 1}
    for component in ("schedule", "metrics", "odds"):
        count = counts[component]
        if type(count) is not int or count < 0:
            raise RuntimeError("fixture component row count is invalid")
        failure = unavailable.get(component)
        if failure:
            if component == "schedule" or count != 0 or failure.get("reason_code") not in RECOVERABLE_COMPONENT_SQLSTATES.values():
                raise RuntimeError("unavailable fixture component retained partial or invalid data")
            manifest[component] = {"state": "unavailable", "rows": 0, "reason_code": failure["reason_code"]}
        else:
            manifest[component] = {"state": "ready", "rows": count}
    return manifest


def current_has_unavailable_components(current: dict[str, Any] | None) -> bool:
    value = (current or {}).get("metadata", {}).get("delivery_components")
    if value is None:
        return False
    if not isinstance(value, dict) or value.get("version") != 1:
        raise RuntimeError("current fixture component manifest is incompatible")
    for component in ("schedule", "metrics", "odds"):
        item = value.get(component)
        if (not isinstance(item, dict) or item.get("state") not in {"ready", "unavailable"}
                or type(item.get("rows")) is not int or item["rows"] < 0
                or (component == "schedule" and item["state"] != "ready")
                or (item["state"] == "unavailable" and
                    (item["rows"] != 0 or item.get("reason_code") not in RECOVERABLE_COMPONENT_SQLSTATES.values()))):
            raise RuntimeError("current fixture component manifest is invalid")
    return any(value[component]["state"] == "unavailable" for component in ("metrics", "odds"))


def fingerprints_match(stored: Any, candidate: dict[str, Any]) -> bool:
    if not isinstance(stored, dict):
        return False
    required = ("version", "algorithm_version", "sha256", "requested_start", "requested_end")
    return all(stored.get(key) == candidate.get(key) for key in required)


def iso_date(value: datetime | date) -> str:
    if isinstance(value, datetime):
        aware = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return aware.astimezone(LONDON).date().isoformat()
    return value.isoformat()


def london_today(moment: datetime | None = None) -> str:
    """Return the current (or supplied) calendar date in the product timezone."""
    instant = moment or datetime.now(UTC)
    aware = instant if instant.tzinfo is not None else instant.replace(tzinfo=UTC)
    return aware.astimezone(LONDON).date().isoformat()


def order_history_rows(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return newest history first with a deterministic fixture-id tie break."""
    return sorted(
        rows,
        key=lambda row: (row["starting_at"], -int(row["id"])),
        reverse=True,
    )


def validate_source_fixture_identity(rows: Iterable[dict[str, Any]]) -> None:
    """Reject duplicate provider fixture IDs before a release can be built."""
    seen: set[int] = set()
    duplicates: set[int] = set()
    for row in rows:
        fixture_id = int(row["id"])
        if fixture_id in seen:
            duplicates.add(fixture_id)
        seen.add(fixture_id)
    if duplicates:
        raise RuntimeError(
            "fixture delivery source contains duplicate fixture ids: "
            + ", ".join(str(value) for value in sorted(duplicates)[:20])
        )


def classify_schedule(
    rows: list[dict[str, Any]],
    start: date,
    end: date,
    *,
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any], list[dict[str, Any]]]:
    """Account for every scoped row before any delivery projection is written.

    Only unresolved, unscored NS identities may be quarantined. They remain
    local after their scheduled kickoff until the provider resolves them; a
    bad live/completed identity or conflicting duplicate is a hard failure.
    This is classification of the persisted source, not proof of provider
    pagination/completeness; consumers must not infer empty unlisted scopes.
    """
    observed_at = now or datetime.now(UTC)
    validate_source_fixture_identity(rows)
    scopes: dict[tuple[int, str], dict[str, Any]] = {}
    eligible: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    suppressed: list[dict[str, Any]] = []

    def scope_for(row: dict[str, Any]) -> dict[str, Any]:
        league_id = row.get("league_id")
        started = row.get("starting_at")
        if (
            isinstance(league_id, bool) or not isinstance(league_id, int) or league_id <= 0
            or not isinstance(started, datetime) or started.tzinfo is None
            or not start.isoformat() <= iso_date(started) < end.isoformat()
        ):
            raise RuntimeError(f"fixture schedule has invalid scope: fixture_id={row.get('id')}")
        key = (league_id, iso_date(started))
        return scopes.setdefault(key, {
            "league_id": key[0], "fixture_date": key[1], "source_rows": 0,
            "accepted_rows": 0, "suppressed_rows": 0, "quarantined_rows": 0,
        })

    for row in sorted(rows, key=lambda value: int(value["id"])):
        fixture_id = row.get("id")
        if isinstance(fixture_id, bool) or not isinstance(fixture_id, int) or fixture_id <= 0:
            raise RuntimeError("fixture schedule has an invalid fixture id")
        scope = scope_for(row)
        scope["source_rows"] += 1
        if row["league_id"] in EXCLUDED_CUPS or is_hidden(row):
            scope["suppressed_rows"] += 1
            suppressed.append({
                "fixture_id": fixture_id, "league_id": row["league_id"],
                "fixture_date": iso_date(row["starting_at"]),
                "reason": "excluded_cup" if row["league_id"] in EXCLUDED_CUPS else "hidden_status",
            })
            continue
        if not row.get("league_name") or not isinstance(row.get("season_id"), int):
            raise RuntimeError(f"fixture schedule has missing league/season metadata: fixture_id={fixture_id}")

        reasons: list[str] = []
        teams = (row.get("home_team_id"), row.get("away_team_id"))
        if any(isinstance(team, bool) or not isinstance(team, int) or team <= 0 for team in teams):
            reasons.append("missing_participants")
        elif teams[0] == teams[1]:
            reasons.append("identical_participants")
        if not row.get("home_team_name") or not row.get("away_team_name"):
            reasons.append("missing_participant_metadata")
        if row.get("provider_placeholder") is True or row.get("provider_participant_placeholder") is True:
            reasons.append("provider_placeholder")
        elif any(str(row.get(f"{side}_team_name") or "").strip().upper() in {"TBC", "TBD"} for side in ("home", "away")):
            reasons.append("unresolved_participant_name")
        if reasons:
            not_started_unresolved = (
                normalize_status(row.get("status")) == "NS"
                and normalize_status(row.get("status_code")) == "NS"
                and all(row.get(field) is None for field in (
                    "home_score", "away_score", "home_ht_score", "away_ht_score",
                ))
            )
            if not not_started_unresolved:
                raise RuntimeError(
                    f"unsafe fixture identity outside unscored NS quarantine: fixture_id={fixture_id} reasons={reasons}"
                )
            scope["quarantined_rows"] += 1
            quarantined.append({
                "fixture_id": fixture_id, "league_id": row["league_id"],
                "fixture_date": iso_date(row["starting_at"]), "reason": reasons[0],
                "reasons": reasons, "home_team_id": teams[0], "away_team_id": teams[1],
                "kickoff_passed": row["starting_at"] <= observed_at,
                "expected_unresolved": expected_unresolved_placeholder(row, observed_at),
            })
            continue
        eligible.append(row)

    accepted, duplicates = reconcile_duplicate_fixtures(eligible, scope="schedule")
    for item in duplicates:
        row = next(row for row in eligible if int(row["id"]) == item["suppressed_fixture_id"])
        scope_for(row)["suppressed_rows"] += 1
        suppressed.append({
            "fixture_id": item["suppressed_fixture_id"], "league_id": row["league_id"],
            "fixture_date": iso_date(row["starting_at"]), "reason": "duplicate",
            "kept_fixture_id": item["kept_fixture_id"],
        })
    for row in accepted:
        scope_for(row)["accepted_rows"] += 1
    rejection_limit = min(
        MAX_SCHEDULE_QUARANTINED_ROWS,
        max(1, int(len(rows) * MAX_SCHEDULE_QUARANTINED_FRACTION)),
    )
    # A future playoff/date scope can contain only explicit unresolved
    # placeholders. Do not let its local 100% quarantine suppress healthy
    # leagues. Identity equality plus unresolved metadata is required; names
    # alone never make a valid fixture ineligible or grant this allowance.
    expected_groups: dict[tuple[int, str], int] = defaultdict(int)
    for item in quarantined:
        if item["expected_unresolved"]:
            expected_groups[(item["league_id"], item["fixture_date"])] += 1
    unexpected_count = sum(not item["expected_unresolved"] for item in quarantined)
    expected_count = sum(expected_groups.values())
    manifest = {
        "version": SCHEDULE_QUALITY_VERSION,
        "policy_version": SCHEDULE_QUALITY_POLICY_VERSION,
        "state": "degraded" if quarantined else "complete",
        "requested_start": start.isoformat(), "requested_end": end.isoformat(),
        "source_rows": len(rows), "accepted_rows": len(accepted),
        "suppressed_rows": len(suppressed), "quarantined_rows": len(quarantined),
        "quarantine_limit": rejection_limit,
        "quarantine_limits": {
            "unexpected_rows": rejection_limit,
            "unresolved_rows_per_scope": MAX_UNRESOLVED_PLACEHOLDERS_PER_SCOPE,
            "unresolved_rows_total": MAX_UNRESOLVED_PLACEHOLDERS_TOTAL,
        },
        "quarantined": quarantined, "suppressed": suppressed,
        "scopes": [scopes[key] for key in sorted(scopes)],
        "input_sha256": hashlib.sha256(json.dumps(
            canonical_semantic_value([
                {field: row.get(field) for field in SCHEDULE_SEMANTIC_FIELDS}
                for row in sorted(rows, key=lambda value: int(value["id"]))
            ]), sort_keys=True, separators=(",", ":"),
        ).encode()).hexdigest(),
    }
    if len(accepted) + len(quarantined) + len(suppressed) != len(rows):
        raise RuntimeError("fixture schedule classification did not account for every source row")
    if (
        unexpected_count > rejection_limit
        or expected_count > MAX_UNRESOLVED_PLACEHOLDERS_TOTAL
        or any(count > MAX_UNRESOLVED_PLACEHOLDERS_PER_SCOPE for count in expected_groups.values())
    ):
        error = RuntimeError(
            f"fixture schedule quarantine limit exceeded: unexpected={unexpected_count} "
            f"unexpected_limit={rejection_limit} unresolved={expected_count} scopes={dict(expected_groups)}"
        )
        error.schedule_quality = manifest
        raise error
    return accepted, manifest, duplicates


def validate_schedule_continuity(
    cur, raw_rows: list[dict[str, Any]], quality: dict[str, Any],
    start: date, end: date, leagues: list[int],
) -> None:
    """Refuse unexplained loss from the previous publication's overlapping scope."""
    cur.execute(
        """
        select s.fixture_id
          from public.fixture_delivery_current_publication p
          join public.fixture_delivery_schedule s on s.release_id = p.release_id
         where p.publication_key = 'fixtures' and s.fixture_date >= %s
           and s.fixture_date < %s and s.league_id = any(%s)
        """, (start, end, leagues),
    )
    previous_ids = {int(row[0]) for row in cur.fetchall()}
    if previous_ids & {int(row["id"]) for row in raw_rows if row.get("pending_provider_identity")}:
        raise RuntimeError("pending provider identity cannot replace a previously published fixture")
    missing = previous_ids - {int(row["id"]) for row in raw_rows}
    if not missing:
        return
    cur.execute(
        "select id, starting_at, status, status_code, league_id from public.fixtures where id = any(%s)",
        (sorted(missing),),
    )
    explained: set[int] = set()
    for fixture_id, started, status, status_code, league_id in cur.fetchall():
        if (
            is_hidden({"status": status, "status_code": status_code})
            or (isinstance(started, datetime) and not start.isoformat() <= iso_date(started) < end.isoformat())
            or league_id in EXCLUDED_CUPS
        ):
            explained.add(int(fixture_id))
    unexplained = missing - explained
    if unexplained:
        raise RuntimeError(f"fixture schedule lost previously published identities: {sorted(unexplained)[:20]}")


def normalize_status(value: Any) -> str:
    return str(value or "").strip().upper().replace("-", "_").replace(" ", "_")


def is_hidden(row: dict[str, Any]) -> bool:
    return normalize_status(row.get("status")) in HIDDEN_STATUSES or normalize_status(
        row.get("status_code")
    ) in HIDDEN_STATUSES


def is_finished(row: dict[str, Any], now: datetime) -> bool:
    status = normalize_status(row.get("status"))
    status_code = normalize_status(row.get("status_code"))
    if status in FINISHED_STATUSES or status_code in FINISHED_STATUSES:
        return True
    if row.get("home_score") is None or row.get("away_score") is None:
        return False
    if not status and not status_code:
        return True
    if status in HISTORICAL_SCORE_STATUSES or status_code in HISTORICAL_SCORE_STATUSES:
        started = row.get("starting_at")
        return isinstance(started, datetime) and now - started >= timedelta(hours=48)
    return False


def parse_leagues(raw: str | None) -> list[int]:
    values = raw or "8,9,12,14,208,271,384,387,462,591,564,567,82,301,600,501,444,72,648,651,779,944,968,989"
    result: list[int] = []
    for token in values.split(","):
        try:
            value = int(token.strip())
        except ValueError:
            continue
        if value not in EXCLUDED_CUPS and value not in result:
            result.append(value)
    if not result:
        raise SystemExit("FIXTURE_DELIVERY_LEAGUES produced an empty non-cup allowlist")
    return result


def verify_fixture_source_freshness(
    cur,
    max_age_minutes: int,
    *,
    refreshed_at_override: str | None = None,
    job_id: str = DEFAULT_FIXTURE_SOURCE_JOB_ID,
    now: datetime | None = None,
    requested_start: date | None = None,
    requested_end: date | None = None,
    leagues: list[int] | None = None,
) -> dict[str, Any]:
    """Require recent fixture-core evidence before publishing or renewing.

    Scoped production callers require a complete, content-bound generation.
    The unscoped legacy helper remains for retained-release compatibility
    checks; its wrapper heartbeat cannot authorize a new production build.
    """
    if requested_start is not None or requested_end is not None or leagues is not None:
        if requested_start is None or requested_end is None or not leagues:
            raise RuntimeError("source generation verification requires the complete publication scope")
        if refreshed_at_override:
            raise RuntimeError("an in-run timestamp cannot replace complete source generation evidence")
        try:
            from scripts.fixture_source_generation import select_generation
        except ModuleNotFoundError:
            from fixture_source_generation import select_generation
        return select_generation(cur,
            datetime.combine(requested_start, datetime.min.time(), LONDON),
            datetime.combine(requested_end, datetime.min.time(), LONDON), leagues,
            max_age_minutes, now=now or datetime.now(UTC))
    if max_age_minutes <= 0:
        raise RuntimeError("fixture source maximum age must be positive")

    current = now or datetime.now(UTC)
    current = current if current.tzinfo is not None else current.replace(tzinfo=UTC)
    evidence_kind = "fixture_core_pipeline_job"

    if refreshed_at_override:
        raw = refreshed_at_override.strip().replace("Z", "+00:00")
        try:
            observed = datetime.fromisoformat(raw)
        except ValueError as error:
            raise RuntimeError("fixture source refresh evidence is malformed") from error
        evidence_kind = "current_fixture_core_export"
    else:
        cur.execute(
            """
            select finished_at
              from operations.pipeline_job_runs
             where job_id = %s and status = 'success'
             order by finished_at desc
             limit 1
            """,
            (job_id,),
        )
        row = cur.fetchone()
        if not row or row[0] is None:
            raise RuntimeError(
                f"fixture source freshness is unverified: no successful {job_id} run"
            )
        observed = row[0]

    observed = observed if observed.tzinfo is not None else observed.replace(tzinfo=UTC)
    age = current.astimezone(UTC) - observed.astimezone(UTC)
    if age < timedelta(minutes=-5):
        raise RuntimeError("fixture source freshness evidence is in the future")
    if age > timedelta(minutes=max_age_minutes):
        raise RuntimeError(
            "fixture source freshness is stale: "
            f"age_minutes={int(age.total_seconds() // 60)} max_age_minutes={max_age_minutes}"
        )
    return {
        "kind": evidence_kind,
        "job_id": job_id,
        "verified_at": observed.astimezone(UTC).isoformat(),
        "age_seconds": max(0, int(age.total_seconds())),
        "max_age_minutes": max_age_minutes,
    }


def bounded_release_pin_expires_at(
    source_freshness: dict[str, Any],
    *,
    now: datetime | None = None,
) -> datetime:
    """Keep the two-hour lease inside the verified source-freshness window."""
    current = now or datetime.now(UTC)
    current = current if current.tzinfo is not None else current.replace(tzinfo=UTC)
    raw_verified_at = str(source_freshness.get("verified_at") or "").replace("Z", "+00:00")
    try:
        verified_at = datetime.fromisoformat(raw_verified_at)
        max_age_minutes = int(source_freshness["max_age_minutes"])
    except (KeyError, TypeError, ValueError) as error:
        raise RuntimeError("fixture source freshness evidence cannot bound the release lease") from error
    verified_at = (
        verified_at if verified_at.tzinfo is not None else verified_at.replace(tzinfo=UTC)
    )
    source_valid_until = verified_at.astimezone(UTC) + timedelta(minutes=max_age_minutes)
    if source_valid_until <= current.astimezone(UTC):
        raise RuntimeError("fixture source freshness expired before release lease calculation")
    return min(current.astimezone(UTC) + timedelta(hours=2), source_valid_until)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date", default=None, help="London date, inclusive (default today)")
    parser.add_argument("--end-date", default=None, help="London date, exclusive (default today + 14 days)")
    parser.add_argument("--leagues", default=None, help="Comma-separated supported league IDs")
    parser.add_argument("--report-out", default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--allow-degraded-components", action="store_true",
        default=os.environ.get("FIXTURE_DELIVERY_ALLOW_DEGRADED_COMPONENTS", "false").lower() == "true",
        help="After compatible readers deploy, permit only classified transient metrics/odds failures with explicit unavailable state.",
    )
    parser.add_argument(
        "--assess-only", action="store_true",
        help="Read a consistent source snapshot, classify the schedule and check continuity without locks, writes or publication.",
    )
    parser.add_argument(
        "--skip-if-publication-active",
        action="store_true",
        help="Exit with a guarded skip instead of waiting when another fixture-delivery publisher owns the advisory lock.",
    )
    parser.add_argument(
        "--min-publish-interval-seconds",
        type=int,
        default=0,
        help="Guarded publisher only: skip when the latest complete publication is newer than this many seconds.",
    )
    parser.add_argument(
        "--on-source-revision",
        action="store_true",
        help="Only start a guarded build when the published source has a pending status or score revision.",
    )
    return parser


def get_dates(args: argparse.Namespace) -> tuple[date, date]:
    start = date.fromisoformat(args.start_date) if args.start_date else date.fromisoformat(london_today())
    end = date.fromisoformat(args.end_date) if args.end_date else start + timedelta(days=14)
    if end <= start:
        raise SystemExit("end date must be after start date")
    return start, end


def validate_session_capable_dsn(url: str) -> None:
    """Reject Supabase transaction pooling for a cross-commit session lock."""
    params = parse_dsn(url)
    if params.get("service") or params.get("servicefile") or os.environ.get("PGSERVICE"):
        raise RuntimeError("fixture publisher requires an explicit database endpoint")
    host = (params.get("host") or os.environ.get("PGHOST") or "localhost").lower()
    raw_port = params.get("port") or os.environ.get("PGPORT") or "5432"
    try:
        port = int(raw_port)
    except ValueError as error:
        raise RuntimeError("fixture publisher requires one explicit database port") from error
    if port == 6543 or ("pooler" in host and port != 5432):
        raise RuntimeError("fixture publisher requires a direct or session-pooler database URL")


def connection():
    url = (
        os.environ.get("SUPABASE_DB_URL_SESSION")
        or os.environ.get("SUPABASE_DB_URL_POOLER")
        or os.environ.get("SUPABASE_DB_URL")
    )
    if not url:
        raise SystemExit("SUPABASE_DB_URL_SESSION, SUPABASE_DB_URL_POOLER, or SUPABASE_DB_URL is required")
    validate_session_capable_dsn(url)
    return psycopg2.connect(url, connect_timeout=20)


def start_run(cur, component: str, start: date, end: date, release_id: str | None = None) -> str:
    cur.execute(
        """
        insert into public.fixture_delivery_refresh_runs
          (component, requested_start, requested_end, release_id)
        values (%s, %s, %s, %s)
        returning id
        """,
        (component, start, end, release_id),
    )
    return str(cur.fetchone()[0])


def finish_run(cur, run_id: str, status: str, stats: dict[str, Any], error: str | None = None) -> None:
    cur.execute(
        """
        update public.fixture_delivery_refresh_runs
           set completed_at = now(), status = %s,
               rows_read = %s, rows_written = %s, rows_rejected = %s,
               rows_missing = %s, rejected_cup_rows = %s,
               source_watermark = %s, error_message = %s, metadata = %s
         where id = %s
        """,
        (
            status,
            int(stats.get("rows_read", 0)),
            int(stats.get("rows_written", 0)),
            int(stats.get("rows_rejected", 0)),
            int(stats.get("rows_missing", 0)),
            int(stats.get("rejected_cup_rows", 0)),
            stats.get("source_watermark"),
            error,
            Json(stats, dumps=lambda value: json.dumps(value, default=str)),
            run_id,
        ),
    )


DELIVERY_COMPONENTS = ("schedule", "metrics", "odds")
EXPECTED_DELIVERY_PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "fixture_delivery_schedule": ("release_id", "fixture_id"),
    "fixture_delivery_metrics": (
        "release_id",
        "fixture_id",
        "team_id",
        "side",
        "metrics_window",
        "metrics_mode",
        "season_scope",
    ),
    "fixture_delivery_odds": (
        "release_id",
        "fixture_id",
        "bookmaker_id",
        "market_key",
        "selection_key",
        "participant_type",
        "participant_id",
        "line_key",
    ),
}


def validate_delivery_schema(cur) -> None:
    """Fail before creating a release if ON CONFLICT keys cannot target the live PKs."""
    cur.execute(
        """
        select t.relname,
               array_agg(a.attname order by key_columns.ordinality)
          from pg_constraint c
          join pg_class t on t.oid = c.conrelid
          join pg_namespace n on n.oid = t.relnamespace
          cross join lateral unnest(c.conkey) with ordinality
               as key_columns(attnum, ordinality)
          join pg_attribute a
            on a.attrelid = t.oid and a.attnum = key_columns.attnum
         where n.nspname = 'public'
           and c.contype = 'p'
           and t.relname = any(%s)
         group by t.relname
        """,
        (list(EXPECTED_DELIVERY_PRIMARY_KEYS),),
    )
    actual = {
        str(row[0]): tuple(str(column) for column in row[1])
        for row in cur.fetchall()
    }
    mismatches = []
    for table, expected in EXPECTED_DELIVERY_PRIMARY_KEYS.items():
        observed = actual.get(table)
        if observed is None:
            mismatches.append(f"{table}: missing primary key")
        elif observed != expected:
            mismatches.append(f"{table}: expected={expected} actual={observed}")
    if mismatches:
        raise RuntimeError("fixture delivery schema mismatch: " + "; ".join(mismatches))


def create_release(cur, start: date, end: date, metadata: dict[str, Any] | None = None) -> str:
    release_id = str(uuid4())
    cur.execute(
        """
        insert into public.fixture_delivery_releases (id, requested_start, requested_end, metadata)
        values (%s, %s, %s, %s)
        """,
        (release_id, start, end, Json(metadata or {})),
    )
    return release_id


def lock_refresh_publication(cur) -> None:
    """Serialize refresh builds so an older run cannot publish after a newer run."""
    cur.execute("select pg_advisory_xact_lock(hashtextextended('fixture_delivery_refresh', 0))")


def try_lock_refresh_publication(cur) -> bool:
    """Try to own the existing fixture-delivery publication lock without waiting."""
    cur.execute("select pg_try_advisory_lock(hashtextextended('fixture_delivery_refresh', 0))")
    return bool(cur.fetchone()[0])


def lock_refresh_publication_session(cur) -> None:
    """Hold publication ownership across the build marker's intermediate commit."""
    cur.execute("select pg_advisory_lock(hashtextextended('fixture_delivery_refresh', 0))")


def current_publication_guard_state(cur) -> dict[str, Any] | None:
    cur.execute(
        """
        select r.id, r.published_at, r.health_checked_at, r.pin_expires_at, r.metadata
          from public.fixture_delivery_current_publication p
          join public.fixture_delivery_releases r on r.id = p.release_id
         where p.publication_key = 'fixtures' and r.status = 'published'
         limit 1
        """
    )
    row = cur.fetchone()
    if not row:
        return None
    return {
        "release_id": str(row[0]),
        "published_at": row[1],
        "health_checked_at": row[2],
        "pin_expires_at": row[3],
        "metadata": row[4] if isinstance(row[4], dict) else {},
    }


def current_resolved_publication_state(cur) -> dict[str, Any] | None:
    """Read the release and the website resolver from one statement snapshot."""
    cur.execute(
        """
        select r.id, r.published_at, r.health_checked_at, r.pin_expires_at,
               r.metadata, resolved.release_id, resolved.state
          from public.fixture_delivery_current_publication p
          left join public.fixture_delivery_releases r on r.id = p.release_id
          cross join lateral public.fixture_delivery_release_resolve(null::uuid) resolved
         where p.publication_key = 'fixtures'
         limit 1
        """
    )
    row = cur.fetchone()
    if not row or row[0] is None:
        return None
    return {
        "release_id": str(row[0]),
        "published_at": row[1],
        "health_checked_at": row[2],
        "pin_expires_at": row[3],
        "metadata": row[4] if isinstance(row[4], dict) else {},
        "resolver_release_id": str(row[5]) if row[5] is not None else None,
        "resolver_state": str(row[6]) if row[6] is not None else None,
    }


def pending_source_revision(cur, current: dict[str, Any] | None) -> bool:
    evidence = (current or {}).get("metadata", {}).get("last_source_freshness_evidence") or {}
    revision = evidence.get("source_revision") or {}
    observed_at = revision.get("recorded_at") or evidence.get("verified_at")
    if not observed_at:
        return False
    cutoff = instant(observed_at)
    cur.execute(
        """
        select exists (
            select 1 from operations.pipeline_job_runs
             where job_id = %s and status = 'success'
               and finished_at >= %s
               and evidence ? 'fixture_source_revision'
               and (
                    (evidence->'fixture_source_revision'->'status_changes') is distinct from '[]'::jsonb
                    or (evidence->'fixture_source_revision'->'displayed_score_changed') is distinct from 'false'::jsonb
               )
               and (finished_at > %s or (
                    evidence->'fixture_source_revision'->>'generation_id' = %s
                    and (evidence->'fixture_source_revision'->>'sequence')::bigint > %s
               ))
        )
        """,
        (REVISION_JOB_ID, cutoff, cutoff, evidence.get("generation_id"),
         revision.get("sequence", 0 if not revision else None)),
    )
    return bool(cur.fetchone()[0])


def publication_skip_reason(
    current: dict[str, Any] | None,
    candidate_evidence: dict[str, Any],
    candidate_pin_expires_at: datetime,
    *,
    guarded: bool,
    min_interval_seconds: int,
    material_source_revision_pending: bool = False,
    now: datetime | None = None,
) -> str | None:
    """Decide only from the committed current release while owning the lock."""
    if current is None:
        return None
    observed_at = now or datetime.now(UTC)
    pin = current.get("pin_expires_at")
    if pin is None or pin <= observed_at:
        return None

    existing_evidence = current.get("metadata", {}).get("last_source_freshness_evidence")
    if isinstance(existing_evidence, dict) and existing_evidence.get("verified_at"):
        existing_source_at = datetime.fromisoformat(str(existing_evidence["verified_at"]).replace("Z", "+00:00"))
        candidate_source_at = datetime.fromisoformat(str(candidate_evidence["verified_at"]).replace("Z", "+00:00"))
        if candidate_source_at < existing_source_at:
            return "newer_current_source"

    # A healthy retry must be able to repair an unavailable optional component
    # without waiting behind the successful schedule's minimum interval.
    if current_has_unavailable_components(current):
        return None

    # This is a retention deadline, potentially extended by certification
    # readers. Publishing a new release leaves the old release and its leases
    # intact; a verified no-op also retains the longer pin via greatest().
    # Compare source provenance above, not independent retention deadlines.

    # The VPS publisher runs hourly. A throttle skip must leave enough
    # evidence runway until that next scheduled attempt; the throttle setting
    # itself is not the cron interval. Operations fails delivery evidence after
    # 90 minutes, so use a full hour as the conservative wait to the next run.
    last_activity = max(
        (value for value in (current.get("published_at"), current.get("health_checked_at")) if value),
        default=None,
    )
    if (
        guarded
        and not material_source_revision_pending
        and min_interval_seconds > 0
        and isinstance(existing_evidence, dict)
        and existing_evidence.get("verified_at")
        and last_activity is not None
        and (observed_at - last_activity).total_seconds() < min_interval_seconds
        and (observed_at - last_activity).total_seconds() + 60 * 60 < 90 * 60
        and (pin - observed_at).total_seconds() >= 45 * 60
    ):
        return "recent_publication_satisfies_guard"
    return None


def verify_superseded_core_skip(
    report: dict[str, Any],
    current: dict[str, Any] | None,
    *,
    now: datetime | None = None,
) -> None:
    """Accept only a superseded primary publication with a supported live pin."""
    if report.get("skipped") is not True or report.get("published") is not False:
        raise RuntimeError("primary publisher did not report a verified skip")
    reason = report.get("skip_reason")
    if reason not in {"newer_current_source", "would_shorten_current_pin"}:
        raise RuntimeError("primary publisher skip reason is not benign")
    if current is None or current["release_id"] != report.get("current_release_id"):
        raise RuntimeError("current fixture publication changed after the skip")
    if (
        current.get("resolver_state") != "current"
        or current.get("resolver_release_id") != current["release_id"]
        or current.get("health_checked_at") is None
    ):
        raise RuntimeError("fixture resolver does not report this release as current")
    observed_at = now or datetime.now(UTC)
    pin = current.get("pin_expires_at")
    if pin is None or pin < observed_at + timedelta(minutes=45):
        raise RuntimeError("current fixture publication lacks 45 minutes of runway")
    evidence = current.get("metadata", {}).get("last_source_freshness_evidence")
    if not isinstance(evidence, dict):
        raise RuntimeError("current fixture publication lacks source evidence")
    try:
        verified_at = datetime.fromisoformat(str(evidence["verified_at"]).replace("Z", "+00:00"))
        max_age_minutes = int(evidence["max_age_minutes"])
        candidate_pin = datetime.fromisoformat(str(report["pin_expires_at"]).replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError) as error:
        raise RuntimeError("fixture publication evidence is malformed") from error
    if max_age_minutes <= 0 or pin > verified_at + timedelta(minutes=max_age_minutes):
        raise RuntimeError("current fixture pin exceeds its source evidence")
    observed_reason = publication_skip_reason(
        current,
        report.get("source_freshness") or {},
        candidate_pin,
        guarded=False,
        min_interval_seconds=0,
        now=observed_at,
    )
    if observed_reason != reason:
        raise RuntimeError("primary skip decision no longer matches the current release")


def verify_superseded_core_skip_report(report_path: str) -> None:
    """Recheck the committed resolver before a primary wrapper reports success."""
    with open(report_path, encoding="utf-8") as handle:
        report = json.load(handle)
    conn = connection()
    try:
        conn.set_session(isolation_level="READ COMMITTED", readonly=True, autocommit=False)
        with conn.cursor() as cur:
            cur.execute("set local statement_timeout = '3000ms'")
            cur.execute("set local lock_timeout = '500ms'")
            current = current_resolved_publication_state(cur)
        verify_superseded_core_skip(report, current)
    finally:
        conn.close()


def guarded_skip_report(report: dict[str, Any], reason: str, **extra: Any) -> dict[str, Any]:
    report.update({"published": False, "skipped": True, "skip_reason": reason})
    report.update(extra)
    return report


def current_publication_semantic_state(cur) -> tuple[str | None, dict[str, Any] | None]:
    cur.execute(
        """
        select r.id, r.metadata
          from public.fixture_delivery_current_publication p
          join public.fixture_delivery_releases r on r.id = p.release_id
         where p.publication_key = 'fixtures' and r.status = 'published'
         limit 1
        """
    )
    row = cur.fetchone()
    if not row:
        return None, None
    metadata = row[1] if isinstance(row[1], dict) else {}
    return str(row[0]), metadata.get("semantic_projection_fingerprint")


def record_verified_noop(
    cur,
    release_id: str,
    start: date,
    end: date,
    source_rows: int,
    completed_rows: int,
    fingerprint: dict[str, Any],
    source_freshness: dict[str, Any],
    projection_counts: dict[str, int],
    pin_expires_at: datetime,
    report: dict[str, Any],
) -> None:
    """Record fresh verification evidence without rewriting projection rows."""
    receipt_rows, _ = require_matching_receipt(cur, release_id)
    if projection_counts.get("odds") != receipt_rows:
        raise RuntimeError("retained odds rows differ from the source-bound receipt")
    component_reads = {
        "schedule": source_rows,
        "metrics": completed_rows,
        "odds": 0,
    }
    for component in DELIVERY_COMPONENTS:
        run_id = start_run(cur, component, start, end, release_id)
        stats = {
            "component_state": "ready",
            "rows_read": component_reads[component],
            "rows_written": 0,
            # Persist the count witnessed in this locked publication
            # transaction. The reader exposes it separately from the live
            # projection count so a later same-count mutation cannot pass.
            "retained_rows": projection_counts[component],
            "semantic_noop": True,
            "projection_reused": True,
            "odds_managed_by": "root-1a-targeted-reconciliation" if component == "odds" else None,
            "semantic_projection_fingerprint": fingerprint,
        }
        if component == "schedule" and report.get("schedule_quality") is not None:
            quality = report["schedule_quality"]
            stats.update({
                "rows_rejected": quality["quarantined_rows"] + quality["suppressed_rows"],
                "schedule_quality": quality,
            })
        finish_run(cur, run_id, "succeeded", stats)
        report["components"][component] = stats

    cur.execute(
        """
        update public.fixture_delivery_releases
           set health_checked_at = now(),
               pin_expires_at = greatest(pin_expires_at, %s),
               metadata = coalesce(metadata, '{}'::jsonb) || %s::jsonb
         where id = %s and status = 'published'
        returning pin_expires_at
        """,
        (
            pin_expires_at,
            json.dumps({
                "semantic_projection_fingerprint": fingerprint,
                "last_semantic_noop_verified_at": datetime.now(UTC).isoformat(),
                "last_source_freshness_evidence": source_freshness,
                **({"schedule_quality": report["schedule_quality"]} if report.get("schedule_quality") is not None else {}),
                **({"delivery_components": report["delivery_components"]} if report.get("delivery_components") is not None else {}),
            }),
            release_id,
        ),
    )
    if cur.rowcount != 1:
        raise RuntimeError(f"current fixture delivery release {release_id} is not published")
    retained_pin_expires_at = cur.fetchone()[0]
    report.update({
        "release_id": release_id,
        "published": False,
        "verified_noop": True,
        "projection_rows_written": 0,
        "projection_rows_verified": projection_counts,
        "source_freshness": source_freshness,
        "pin_expires_at": retained_pin_expires_at.isoformat(),
        "semantic_projection_fingerprint": fingerprint,
    })


def validate_release_components(
    cur,
    release_id: str,
    schedule_fixture_ids: list[int],
    unavailable: dict[str, dict[str, Any]] | None = None,
) -> dict[str, int]:
    """Validate component completeness before exposing a release."""
    counts: dict[str, int] = {}
    for component, table in (
        ("schedule", "fixture_delivery_schedule"),
        ("metrics", "fixture_delivery_metrics"),
        ("odds", "fixture_delivery_odds"),
    ):
        cur.execute(
            f"select count(*) from public.{table} where release_id = %s",
            (release_id,),
        )
        counts[component] = int(cur.fetchone()[0])

    cur.execute(
        "select fixture_id from public.fixture_delivery_schedule where release_id = %s",
        (release_id,),
    )
    actual_schedule_ids = [int(row[0]) for row in cur.fetchall()]
    if set(actual_schedule_ids) != set(int(value) for value in schedule_fixture_ids) or len(actual_schedule_ids) != len(schedule_fixture_ids):
        raise RuntimeError(
            "fixture delivery schedule identity mismatch: "
            f"expected={sorted(set(schedule_fixture_ids))[:20]} actual={sorted(set(actual_schedule_ids))[:20]}"
        )

    cur.execute(
        """
        select m.fixture_id, m.team_id, m.side, m.metrics_window, m.metrics_mode,
               m.season_scope, m.source_max_starting_at >= s.starting_at
          from public.fixture_delivery_metrics m
          left join public.fixture_delivery_schedule s using (release_id, fixture_id)
         where m.release_id = %s
        """,
        (release_id,),
    )
    observed_metrics = cur.fetchall()
    unsafe_metrics = sorted({int(row[0]) for row in observed_metrics if row[6]})
    if unsafe_metrics:
        raise RuntimeError(f"fixture delivery metrics include non-prematch history: {unsafe_metrics[:20]}")
    metric_rows = [
        {
            "fixture_id": int(row[0]),
            "team_id": int(row[1]),
            "side": str(row[2]),
            "metrics_window": int(row[3]),
            "metrics_mode": str(row[4]),
            "season_scope": str(row[5]),
        }
        for row in observed_metrics
    ]
    cur.execute(
        """
        select fixture_id, home_team_id, away_team_id
          from public.fixture_delivery_schedule
         where release_id = %s
        """,
        (release_id,),
    )
    schedule_teams = {
        int(row[0]): {"home": int(row[1]), "away": int(row[2])}
        for row in cur.fetchall()
    }
    unavailable = unavailable or {}
    if "metrics" not in unavailable:
        validate_metric_identity_set(schedule_fixture_ids, metric_rows, schedule_teams)
    elif metric_rows:
        raise RuntimeError("unavailable fixture metrics retained partial rows")
    if counts["metrics"] != len(metric_rows):
        raise RuntimeError(
            f"fixture delivery metrics row count mismatch: expected={len(metric_rows)} actual={counts['metrics']}"
        )


    cur.execute(
        "select distinct fixture_id from public.fixture_delivery_odds where release_id = %s",
        (release_id,),
    )
    odds_fixture_ids = {int(row[0]) for row in cur.fetchall()}
    unknown_odds_ids = odds_fixture_ids - set(int(value) for value in schedule_fixture_ids)
    if unknown_odds_ids:
        raise RuntimeError(
            f"fixture delivery odds identity mismatch: unknown fixture ids={sorted(unknown_odds_ids)[:20]}"
        )
    component_manifest(counts, unavailable)
    return counts


def validate_metric_identity_set(
    schedule_fixture_ids: Iterable[int],
    metric_rows: Iterable[dict[str, Any]],
    schedule_teams: dict[int, dict[str, int]] | None = None,
) -> None:
    """Require the complete metric identity set and valid scheduled teams."""
    fixture_ids = {int(value) for value in schedule_fixture_ids}
    rows = list(metric_rows)
    has_scope = any("season_scope" in row for row in rows)
    scopes: tuple[str | None, ...] = METRIC_SEASON_SCOPES if has_scope else (None,)
    expected = {
        (
            fixture_id,
            schedule_teams[fixture_id][side] if schedule_teams else None,
            side,
            window,
            mode,
            season_scope,
        )
        for fixture_id in fixture_ids
        for side in ("home", "away")
        for window in METRIC_WINDOWS
        for mode in METRIC_MODES
        for season_scope in scopes
    }
    actual = {
        (
            int(row["fixture_id"]),
            int(row["team_id"]) if schedule_teams else None,
            str(row["side"]),
            int(row["metrics_window"]),
            str(row["metrics_mode"]),
            str(row["season_scope"]) if has_scope else None,
        )
        for row in rows
    }
    if actual != expected:
        missing = sorted(expected - actual, key=str)
        extra = sorted(actual - expected, key=str)
        raise RuntimeError(
            "fixture delivery metrics identity mismatch: "
            f"missing={missing[:20]} extra={extra[:20]}"
        )



def publish_release(
    cur,
    release_id: str,
    counts: dict[str, int],
    source_watermark: datetime | None,
    semantic_fingerprint: dict[str, Any] | None = None,
    pin_expires_at: datetime | None = None,
    source_freshness: dict[str, Any] | None = None,
    schedule_quality: dict[str, Any] | None = None,
    delivery_components: dict[str, Any] | None = None,
) -> None:
    """Switch the sole customer-visible pointer inside the caller's transaction."""
    publication_metadata: dict[str, Any] = {}
    if semantic_fingerprint is not None:
        publication_metadata["semantic_projection_fingerprint"] = semantic_fingerprint
    if source_freshness is not None:
        publication_metadata["last_source_freshness_evidence"] = source_freshness
    if schedule_quality is not None:
        publication_metadata["schedule_quality"] = schedule_quality
    if delivery_components is not None:
        publication_metadata["delivery_components"] = delivery_components
    cur.execute(
        """
        update public.fixture_delivery_releases
           set status = 'published', published_at = now(),
               health_checked_at = now(),
               pin_expires_at = coalesce(%s, now() + interval '2 hours'),
               source_watermark = %s,
               schedule_rows = %s,
               metrics_rows = %s, odds_rows = %s,
               metadata = coalesce(metadata, '{}'::jsonb) || %s::jsonb
         where id = %s and status = 'building'
        """,
        (
            pin_expires_at,
            source_watermark,
            counts.get("schedule", 0),
            counts.get("metrics", 0),
            counts.get("odds", 0),
            json.dumps(publication_metadata),
            release_id,
        ),
    )
    if cur.rowcount != 1:
        raise RuntimeError(f"fixture delivery release {release_id} is not buildable")
    source_id = (source_freshness or {}).get("generation_id")
    if not source_id:
        raise RuntimeError("fixture odds publication requires a verified source generation")
    record_receipt(
        cur, release_id, kind="publication",
        source_ref=f"fixture_source_generation:{source_id}",
        rows_written=counts.get("odds", 0),
    )
    cur.execute(
        """
        insert into public.fixture_delivery_current_publication (publication_key, release_id)
        values ('fixtures', %s)
        on conflict (publication_key) do update
          set release_id = excluded.release_id, updated_at = now()
        """,
        (release_id,),
    )


def finalize_release(
    conn,
    cur,
    release_id: str,
    counts: dict[str, int],
    source_watermark: datetime | None,
    report: dict[str, Any],
    semantic_fingerprint: dict[str, Any] | None = None,
    pin_expires_at: datetime | None = None,
    source_freshness: dict[str, Any] | None = None,
) -> None:
    """Publish durably before best-effort retention cleanup.

    Garbage collection is operational housekeeping, not part of the customer
    publication transaction. A large expired release must never roll back a
    fully validated replacement and leave the website pinned to stale data.
    """
    publish_release(
        cur,
        release_id,
        counts,
        source_watermark,
        semantic_fingerprint,
        pin_expires_at,
        source_freshness,
        report.get("schedule_quality"),
        report.get("delivery_components"),
    )
    report["release_id"] = release_id
    report["published"] = True
    if semantic_fingerprint is not None:
        report["semantic_projection_fingerprint"] = semantic_fingerprint
    conn.commit()

    try:
        cur.execute("select public.fixture_delivery_gc()")
        report["garbage_collected_releases"] = int(cur.fetchone()[0] or 0)
        report["garbage_collection_status"] = "succeeded"
        conn.commit()
    except Exception as error:
        conn.rollback()
        report["garbage_collected_releases"] = 0
        report["garbage_collection_status"] = "degraded"
        report["garbage_collection_error_class"] = type(error).__name__
        LOG.warning(
            "fixture delivery release %s remains published; retention cleanup failed",
            release_id,
            exc_info=True,
        )


def fail_release(release_id: str | None, error_message: str, report: dict[str, Any] | None = None) -> None:
    """Persist failure state after the build transaction has rolled back."""
    conn = connection()
    try:
        with conn.cursor() as cur:
            failure_metadata = {
                "failure_stage": (report or {}).get("stage", "unknown"),
                **({"schedule_quality": report["schedule_quality"]} if report and report.get("schedule_quality") else {}),
                **({"last_source_freshness_evidence": report["source_freshness"]} if report and report.get("source_freshness") else {}),
                "component_failures": {
                    component: {key: stats[key] for key in ("component_state", "reason_code", "sqlstate", "error_class", "error_message") if key in stats}
                    for component, stats in (report or {}).get("components", {}).items()
                    if stats.get("component_state") == "unavailable"
                },
            }
            if release_id is None:
                if not report:
                    return
                release_id = create_release(
                    cur, date.fromisoformat(report["start_date"]),
                    date.fromisoformat(report["end_date"]), failure_metadata,
                )
                report["release_id"] = release_id
            cur.execute(
                """
                update public.fixture_delivery_releases
                   set status = 'failed', failed_at = now(), error_message = %s,
                       metadata = coalesce(metadata, '{}'::jsonb) || %s::jsonb
                 where id = %s and status = 'building'
                """,
                (error_message[:4000], Json(failure_metadata), release_id),
            )
        conn.commit()
    finally:
        conn.close()


FIXTURE_IDENTITY_FIELDS = (
    "league_id",
    "season_id",
    "starting_at",
    "home_team_id",
    "away_team_id",
    "status",
    "status_code",
    "home_score",
    "away_score",
    "home_ht_score",
    "away_ht_score",
)


def reconcile_duplicate_fixtures(
    rows: list[dict[str, Any]],
    *,
    scope: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Suppress exact provider duplicates and fail closed on conflicting identities."""
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        key = (
            row.get("league_id"),
            row.get("season_id"),
            row.get("starting_at"),
            row.get("home_team_id"),
            row.get("away_team_id"),
        )
        grouped.setdefault(key, []).append(row)

    reconciled: list[dict[str, Any]] = []
    suppressions: list[dict[str, Any]] = []
    for key, candidates in grouped.items():
        if len(candidates) == 1:
            reconciled.append(candidates[0])
            continue
        signatures = {
            tuple(row.get(field) for field in FIXTURE_IDENTITY_FIELDS)
            for row in candidates
        }
        def source_time(row: dict[str, Any]) -> datetime | None:
            value = row.get("source_updated_at")
            if isinstance(value, str):
                value = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if not isinstance(value, datetime):
                return None
            return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)

        # A provider can replace an unscored scheduled identity with a new ID
        # for the same match. Accept only a later, scored full-time successor;
        # all other conflicting duplicate states still fail closed.
        if len(signatures) != 1:
            pending = [
                row for row in candidates
                if row.get("status") == row.get("status_code") == "NS"
            ]
            finished = [
                row for row in candidates
                if row.get("status") == row.get("status_code") == "FT"
            ]
            valid_progression = (
                len(candidates) == len(pending) + len(finished) == 2
                and len(pending) == len(finished) == 1
                and all(
                    pending[0].get(field) is None
                    for field in ("home_score", "away_score", "home_ht_score", "away_ht_score")
                )
                and all(
                    isinstance(finished[0].get(field), int)
                    and finished[0][field] >= 0
                    for field in ("home_score", "away_score")
                )
                and source_time(pending[0]) is not None
                and source_time(finished[0]) is not None
                and source_time(finished[0]) > source_time(pending[0])
            )
            if not valid_progression:
                raise RuntimeError(
                    f"conflicting duplicate fixtures in {scope}: key={key!r} "
                    f"fixture_ids={sorted(int(row['id']) for row in candidates)}"
                )

        def rank(row: dict[str, Any]) -> tuple[datetime, int]:
            value = source_time(row) or datetime.min.replace(tzinfo=UTC)
            return value, int(row["id"])

        winner = max(candidates, key=rank)
        reconciled.append(winner)
        for row in candidates:
            if row is winner:
                continue
            suppressions.append(
                {
                    "scope": scope,
                    "kept_fixture_id": int(winner["id"]),
                    "suppressed_fixture_id": int(row["id"]),
                    "league_id": int(row["league_id"]),
                    "starting_at": row["starting_at"].isoformat()
                    if isinstance(row.get("starting_at"), datetime)
                    else str(row.get("starting_at")),
                    "home_team_id": int(row["home_team_id"]),
                    "away_team_id": int(row["away_team_id"]),
                }
            )
    reconciled.sort(key=lambda row: (row.get("starting_at"), row.get("league_id"), row.get("id")))
    return reconciled, suppressions


def source_fixtures(cur, start: date, end: date, leagues: list[int]) -> list[dict[str, Any]]:
    cur.execute(
        """
        select f.id, f.starting_at, f.status, f.status_code, f.league_id,
               f.season_id, f.home_team_id, f.away_team_id,
               f.home_score, f.away_score, f.home_ht_score, f.away_ht_score,
               l.name as league_name, l.image_path as league_logo,
               ht.name as home_team_name, ht.short_code as home_team_short_code,
               ht.image_path as home_team_image_path,
               at.name as away_team_name, at.short_code as away_team_short_code,
               at.image_path as away_team_image_path,
               f.updated_at as source_updated_at,
               f.provider_placeholder, f.provider_participant_placeholder, f.provider_observed_at
          from public.fixtures f
          left join public.leagues l on l.id = f.league_id
          left join public.teams ht on ht.id = f.home_team_id
          left join public.teams at on at.id = f.away_team_id
         where f.starting_at >= (%s::date at time zone 'Europe/London')
           and f.starting_at < (%s::date at time zone 'Europe/London')
           and f.league_id = any(%s)
           and f.league_id <> all(%s)
         order by f.starting_at, f.league_id, f.id
        """,
        (start, end, leagues, list(EXCLUDED_CUPS)),
    )
    columns = [description[0] for description in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def pending_source_fixtures(cur, evidence: dict[str, Any], start: date, end: date, leagues: list[int]) -> list[dict]:
    pending = evidence.get("pending_identities", [])
    visible = [row for row in pending if row["league_id"] in leagues
               and start.isoformat() <= iso_date(datetime.fromisoformat(row["starting_at"])) < end.isoformat()]
    if not visible:
        return []
    cur.execute("select id, name from public.leagues where id = any(%s)", (sorted({row["league_id"] for row in visible}),))
    names = dict(cur.fetchall())
    return [
        {**row, "starting_at": datetime.fromisoformat(row["starting_at"]),
         "league_name": names.get(row["league_id"]), "status": "NS", "status_code": "NS",
         "provider_placeholder": False, "pending_provider_identity": True}
        for row in visible
    ]


def all_completed_fixtures(cur, leagues: list[int]) -> list[dict[str, Any]]:
    cur.execute(
        """
        select id, starting_at, status, status_code, league_id, season_id,
               home_team_id, away_team_id, home_score, away_score,
               home_ht_score, away_ht_score, updated_at as source_updated_at
          from public.fixtures
         where league_id = any(%s)
           and league_id <> all(%s)
           and home_score is not null and away_score is not null
           and starting_at <= now()
         order by starting_at desc, id asc
        """,
        (leagues, list(EXCLUDED_CUPS)),
    )
    columns = [description[0] for description in cur.description]
    now = datetime.now(UTC)
    rows = [dict(zip(columns, row)) for row in cur.fetchall()]
    return order_history_rows(row for row in rows if not is_hidden(row) and is_finished(row, now))


def upsert_schedule(cur, rows: list[dict[str, Any]], start: date, end: date, release_id: str) -> int:
    values = [
        (
            release_id,
            row["id"],
            iso_date(row["starting_at"]),
            row["starting_at"],
            row.get("status"),
            row.get("status_code"),
            row["league_id"],
            row.get("season_id"),
            row["home_team_id"],
            row["away_team_id"],
            row.get("home_score"),
            row.get("away_score"),
            row["league_name"],
            row.get("league_logo"),
            row["home_team_name"],
            row.get("home_team_short_code"),
            row.get("home_team_image_path"),
            row["away_team_name"],
            row.get("away_team_short_code"),
            row.get("away_team_image_path"),
            datetime.now(UTC),
        )
        for row in rows
        if row["league_id"] not in EXCLUDED_CUPS and not is_hidden(row)
    ]
    if values:
        execute_values(
            cur,
            """
            insert into public.fixture_delivery_schedule
              (release_id, fixture_id, fixture_date, starting_at, status, status_code,
               league_id, season_id, home_team_id, away_team_id, home_score,
               away_score, league_name, league_logo, home_team_name,
               home_team_short_code, home_team_image_path, away_team_name,
               away_team_short_code, away_team_image_path, source_updated_at)
            values %s
            on conflict (release_id, fixture_id) do update set
              fixture_date = excluded.fixture_date,
              starting_at = excluded.starting_at,
              status = excluded.status,
              status_code = excluded.status_code,
              league_id = excluded.league_id,
              season_id = excluded.season_id,
              home_team_id = excluded.home_team_id,
              away_team_id = excluded.away_team_id,
              home_score = excluded.home_score,
              away_score = excluded.away_score,
              league_name = excluded.league_name,
              league_logo = excluded.league_logo,
              home_team_name = excluded.home_team_name,
              home_team_short_code = excluded.home_team_short_code,
              home_team_image_path = excluded.home_team_image_path,
              away_team_name = excluded.away_team_name,
              away_team_short_code = excluded.away_team_short_code,
              away_team_image_path = excluded.away_team_image_path,
              source_updated_at = excluded.source_updated_at,
              published_at = now()
            """,
            values,
            page_size=500,
        )
    valid_ids = [row["id"] for row in rows if row["league_id"] not in EXCLUDED_CUPS and not is_hidden(row)]
    if valid_ids:
        cur.execute(
            """
             delete from public.fixture_delivery_schedule
             where release_id = %s and fixture_date >= %s and fixture_date < %s
               and not (fixture_id = any(%s))
            """,
            (release_id, start, end, valid_ids),
        )
    else:
        cur.execute(
            "delete from public.fixture_delivery_schedule where release_id = %s and fixture_date >= %s and fixture_date < %s",
            (release_id, start, end),
        )
    return len(values)


def validate_schedule_projection(cur, rows: list[dict[str, Any]], release_id: str) -> None:
    """Fail the publication if the delivery projection disagrees with source rows."""
    if not rows:
        return
    fixture_ids = [int(row["id"]) for row in rows]
    cur.execute(
        """
        select fixture_id, status, status_code, home_score, away_score
          from public.fixture_delivery_schedule
         where release_id = %s and fixture_id = any(%s)
        """,
        (release_id, fixture_ids),
    )
    projected = {int(row[0]): row[1:] for row in cur.fetchall()}
    mismatches: list[str] = []
    for source in rows:
        fixture_id = int(source["id"])
        actual = projected.get(fixture_id)
        expected = (
            source.get("status"),
            source.get("status_code"),
            source.get("home_score"),
            source.get("away_score"),
        )
        if actual is None or tuple(actual) != expected:
            mismatches.append(
                f"{fixture_id}: expected={expected!r} actual={actual!r}"
            )
    if mismatches:
        raise RuntimeError(
            "fixture delivery projection mismatch after upsert: "
            + "; ".join(mismatches[:20])
        )


def empty_metrics() -> dict[str, Any]:
    return {
        "avgPoints": None,
        "over15Pct": None,
        "over25Pct": None,
        "bttsPct": None,
        "wins": 0,
        "draws": 0,
        "losses": 0,
        "goalsScored": 0,
        "goalsConceded": 0,
        "cleanSheets": 0,
        "avgGoalsScored": None,
        "avgGoalsConceded": None,
        "avgTotalGoals": None,
        "firstGoalBefore30Pct": None,
        "zeroZeroHtPct": None,
        "bttsHtPct": None,
        "sample": 0,
        "lastFiveForm": [],
    }


def sample_status(sample: int) -> str:
    if sample <= 0:
        return "none"
    return "complete" if sample >= MIN_FORM_SAMPLE else "partial"


def add_metrics_provenance(metrics: dict[str, Any], mode: str) -> dict[str, Any]:
    """Persist the selected bucket and sample state alongside its values."""
    sample = int(metrics.get("sample") or 0)
    metrics["metricsSource"] = mode
    metrics["sampleStatus"] = sample_status(sample)
    return metrics


def build_season_scoped_history(
    completed: list[dict[str, Any]],
) -> dict[tuple[int, int, int], list[dict[str, Any]]]:
    """Index completed fixtures by league, season, and participating team."""
    history: dict[tuple[int, int, int], list[dict[str, Any]]] = defaultdict(list)
    for row in completed:
        if row.get("season_id") is None:
            continue
        league_id = int(row["league_id"])
        season_id = int(row["season_id"])
        history[(league_id, season_id, int(row["home_team_id"]))].append(row)
        history[(league_id, season_id, int(row["away_team_id"]))].append(row)
    for key, rows in history.items():
        history[key] = order_history_rows(rows)
    return history


def build_league_scoped_history(
    completed: list[dict[str, Any]],
) -> dict[tuple[int, int], list[dict[str, Any]]]:
    """Index completed fixtures by league and participating team across seasons."""
    history: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    for row in completed:
        league_id = int(row["league_id"])
        history[(league_id, int(row["home_team_id"]))].append(row)
        history[(league_id, int(row["away_team_id"]))].append(row)
    for key, rows in history.items():
        history[key] = order_history_rows(rows)
    return history


def calculate_metrics(history: list[dict[str, Any]], team_id: int, window: int, venue: str | None) -> tuple[dict[str, Any], datetime | None]:
    selected: list[dict[str, Any]] = []
    for row in history:
        is_home = int(row["home_team_id"]) == team_id
        if venue == "home" and not is_home:
            continue
        if venue == "away" and is_home:
            continue
        selected.append(row)
        if len(selected) >= window:
            break
    if not selected:
        return empty_metrics(), None
    points: list[int] = []
    hits15 = hits25 = btts = wins = draws = losses = gf = ga = clean = 0
    zero_ht = btts_ht = ht_sample = 0
    forms: list[str] = []
    for row in selected:
        is_home = int(row["home_team_id"]) == team_id
        team_goals = int(row["home_score"] if is_home else row["away_score"])
        opp_goals = int(row["away_score"] if is_home else row["home_score"])
        gf += team_goals
        ga += opp_goals
        total = int(row["home_score"]) + int(row["away_score"])
        hits15 += int(total >= 2)
        hits25 += int(total >= 3)
        btts += int(int(row["home_score"]) > 0 and int(row["away_score"]) > 0)
        clean += int(opp_goals == 0)
        if team_goals > opp_goals:
            points.append(3); wins += 1; forms.append("W")
        elif team_goals < opp_goals:
            points.append(0); losses += 1; forms.append("L")
        else:
            points.append(1); draws += 1; forms.append("D")
        if row.get("home_ht_score") is not None and row.get("away_ht_score") is not None:
            ht_sample += 1
            zero_ht += int(int(row["home_ht_score"]) + int(row["away_ht_score"]) == 0)
            btts_ht += int(int(row["home_ht_score"]) > 0 and int(row["away_ht_score"]) > 0)
    games = len(selected)
    metrics = {
        "avgPoints": sum(points) / games,
        "over15Pct": hits15 / games * 100,
        "over25Pct": hits25 / games * 100,
        "bttsPct": btts / games * 100,
        "wins": wins,
        "draws": draws,
        "losses": losses,
        "goalsScored": gf,
        "goalsConceded": ga,
        "cleanSheets": clean,
        "avgGoalsScored": gf / games,
        "avgGoalsConceded": ga / games,
        "avgTotalGoals": (gf + ga) / games,
        "firstGoalBefore30Pct": None,
        "zeroZeroHtPct": zero_ht / ht_sample * 100 if ht_sample else None,
        "bttsHtPct": btts_ht / ht_sample * 100 if ht_sample else None,
        "sample": games,
        "lastFiveForm": forms[:5],
    }
    return metrics, max(row["starting_at"] for row in selected)


def history_rows_for_fixture(
    history: list[dict[str, Any]],
    fixture: dict[str, Any],
) -> list[dict[str, Any]]:
    """Select historical form strictly before the target kickoff."""
    fixture_time = fixture["starting_at"]
    return [row for row in history if row["starting_at"] < fixture_time]


def write_metrics(
    cur,
    schedule: list[dict[str, Any]],
    completed: list[dict[str, Any]],
    release_id: str,
) -> tuple[int, dict[str, int]]:
    history_by_team_league = build_league_scoped_history(completed)
    history_by_team_season = build_season_scoped_history(completed)

    values = []
    coverage = {
        "overall_none": 0,
        "overall_partial": 0,
        "overall_complete": 0,
        "venue_none": 0,
        "venue_partial": 0,
        "venue_complete": 0,
        "venue_empty_overall_available": 0,
    }
    for season_scope in METRIC_SEASON_SCOPES:
        for mode in METRIC_MODES:
            for status in ("none", "partial", "complete"):
                coverage[f"{season_scope}_{mode}_{status}"] = 0
        coverage[f"{season_scope}_venue_empty_overall_available"] = 0
    for fixture in schedule:
        for side, team_id in (("home", int(fixture["home_team_id"])), ("away", int(fixture["away_team_id"]))):
            for season_scope, history in (
                ("all", history_by_team_league),
                ("current", history_by_team_season),
            ):
                history_key = (
                    (int(fixture["league_id"]), team_id)
                    if season_scope == "all"
                    else (
                        int(fixture["league_id"]),
                        int(fixture["season_id"]),
                        team_id,
                    ) if fixture.get("season_id") is not None else None
                )
                prior = history_rows_for_fixture(
                    history.get(history_key, []) if history_key is not None else [], fixture
                )
                for window in METRIC_WINDOWS:
                    samples: dict[str, int] = {}
                    for mode, venue in (("overall", None), ("venue", side)):
                        metrics, max_source = calculate_metrics(prior, team_id, window, venue)
                        add_metrics_provenance(metrics, mode)
                        status = str(metrics["sampleStatus"])
                        coverage[f"{mode}_{status}"] += 1
                        coverage[f"{season_scope}_{mode}_{status}"] += 1
                        samples[mode] = int(metrics.get("sample") or 0)
                        values.append(
                            (
                                release_id,
                                fixture["id"], team_id, side, window, mode, season_scope, Json(metrics),
                                max_source,
                            )
                        )
                    if samples["venue"] == 0 and samples["overall"] > 0:
                        coverage["venue_empty_overall_available"] += 1
                        coverage[f"{season_scope}_venue_empty_overall_available"] += 1
    if values:
        execute_values(
            cur,
            """
            insert into public.fixture_delivery_metrics
              (release_id, fixture_id, team_id, side, metrics_window, metrics_mode,
               season_scope, metrics, source_max_starting_at)
            values %s
            on conflict (release_id, fixture_id, team_id, side, metrics_window, metrics_mode, season_scope) do update set
              metrics = excluded.metrics,
              source_max_starting_at = excluded.source_max_starting_at, computed_at = now()
            """,
            values,
            page_size=1000,
        )
    return len(values), coverage


def source_odds(cur, fixture_ids: list[int], release_id: str) -> list[dict[str, Any]]:
    if not fixture_ids:
        return []
    cur.execute(
        """
        select o.fixture_id, o.bookmaker_id, o.market_key, o.selection_key,
               coalesce(o.participant_type, 'team') as participant_type,
               coalesce(o.participant_id, 0) as participant_id,
               o.line, o.price_decimal, o.price_american,
               o.last_updated_at as source_last_updated_at
          from public.odds_outcomes o
          join public.fixture_delivery_schedule s
            on s.release_id = %s and s.fixture_id = o.fixture_id
         where o.fixture_id = any(%s)
           and o.bookmaker_id = any(%s)
           and lower(o.market_key) = any(%s)
           and o.price_decimal > 1 and o.price_decimal <= 500
           and s.league_id <> all(%s)
        """,
        (release_id, fixture_ids, list(ACTIVE_BOOKMAKERS), list(MONEYLINE_MARKETS), list(EXCLUDED_CUPS)),
    )
    columns = [description[0] for description in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def write_odds(cur, rows: list[dict[str, Any]], release_id: str) -> int:
    values = []
    for row in rows:
        line = row.get("line")
        line_key = line if line is not None else Decimal("-9999")
        values.append(
            (
                release_id,
                row["fixture_id"], row["bookmaker_id"], row["market_key"], row["selection_key"],
                row["participant_type"], row["participant_id"], line, line_key,
                row["price_decimal"], row.get("price_american"), row.get("source_last_updated_at"),
                datetime.now(UTC),
            )
        )
    if values:
        execute_values(
            cur,
            """
            insert into public.fixture_delivery_odds
              (release_id, fixture_id, bookmaker_id, market_key, selection_key, participant_type,
               participant_id, line, line_key, price_decimal, price_american,
               source_last_updated_at, observed_at)
            values %s
            on conflict (release_id, fixture_id, bookmaker_id, market_key, selection_key,
                         participant_type, participant_id, line_key) do update set
              line = excluded.line, price_decimal = excluded.price_decimal,
              price_american = excluded.price_american,
              source_last_updated_at = excluded.source_last_updated_at,
              observed_at = excluded.observed_at
            """,
            values,
            page_size=1000,
        )
    return len(values)


def run(args: argparse.Namespace) -> dict[str, Any]:
    start, end = get_dates(args)
    leagues = parse_leagues(args.leagues or os.environ.get("FIXTURE_DELIVERY_LEAGUES"))
    report: dict[str, Any] = {
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "leagues": leagues,
        "excluded_cups": sorted(EXCLUDED_CUPS),
        "components": {},
        "stage": "preflight",
    }
    if args.dry_run:
        LOG.info("dry-run: non-cup leagues=%s range=%s..%s", leagues, start, end)
        return report

    assess_only = bool(getattr(args, "assess_only", False))
    revision_only = bool(getattr(args, "on_source_revision", False))
    if revision_only and (assess_only or not args.skip_if_publication_active):
        raise ValueError("source-revision mode requires guarded publication")
    allow_degraded = bool(getattr(args, "allow_degraded_components", False))
    unavailable_components: dict[str, dict[str, Any]] = {}
    conn = connection()
    conn.set_session(isolation_level="REPEATABLE READ", readonly=assess_only, autocommit=False)
    release_id: str | None = None
    try:
        if revision_only:
            with conn.cursor() as cur:
                cur.execute("set local statement_timeout = '3s'")
                if not pending_source_revision(cur, current_publication_guard_state(cur)):
                    return guarded_skip_report(report, "no_pending_source_revision")
            conn.rollback()
        if not assess_only:
            with conn.cursor() as cur:
                if args.skip_if_publication_active:
                    if not try_lock_refresh_publication(cur):
                        return guarded_skip_report(report, "publication_active")
                else:
                    lock_refresh_publication_session(cur)
            # Start a new snapshot after ownership, including after lock waits.
            conn.commit()

        with conn.cursor() as cur:
            if not assess_only:
                try:
                    from scripts.fixture_source_generation import lock_source_writes
                except ModuleNotFoundError:
                    from fixture_source_generation import lock_source_writes
                lock_source_writes(cur, shared=True)
            validate_delivery_schema(cur)
            report["stage"] = "source_freshness"
            source_freshness = verify_fixture_source_freshness(
                cur,
                int(
                    os.environ.get(
                        "FIXTURE_DELIVERY_SOURCE_MAX_AGE_MINUTES",
                        DEFAULT_FIXTURE_SOURCE_MAX_AGE_MINUTES,
                    )
                ),
                refreshed_at_override=os.environ.get("FIXTURE_DELIVERY_SOURCE_REFRESHED_AT"),
                job_id=os.environ.get(
                    "FIXTURE_DELIVERY_SOURCE_JOB_ID",
                    DEFAULT_FIXTURE_SOURCE_JOB_ID,
                ),
                requested_start=start, requested_end=end, leagues=leagues,
            )
            report["source_freshness"] = source_freshness
            pin_expires_at = bounded_release_pin_expires_at(source_freshness)
            report["pin_expires_at"] = pin_expires_at.isoformat()
            current_publication = current_publication_guard_state(cur)
            # Recheck after obtaining publication ownership. The early signal
            # schedules work only. Exact source proof still governs the build.
            pending_revision = bool(args.skip_if_publication_active) and pending_source_revision(cur, current_publication)
            if revision_only and not pending_revision:
                return guarded_skip_report(report, "no_pending_source_revision")
            if pending_revision:
                report["material_source_revision_pending"] = True
            skip_reason = publication_skip_reason(
                current_publication,
                source_freshness,
                pin_expires_at,
                guarded=bool(args.skip_if_publication_active) and not assess_only,
                min_interval_seconds=max(int(args.min_publish_interval_seconds or 0), 0),
                material_source_revision_pending=pending_revision,
            )
            if skip_reason and not assess_only:
                return guarded_skip_report(
                    report,
                    skip_reason,
                    current_release_id=current_publication["release_id"],
                    current_pin_expires_at=current_publication["pin_expires_at"].isoformat(),
                )
            report["stage"] = "schedule_validation"
            raw_source = source_fixtures(cur, start, end, leagues)
            raw_source.extend(pending_source_fixtures(cur, source_freshness, start, end, leagues))
            valid_schedule, schedule_quality, schedule_suppressions = classify_schedule(raw_source, start, end)
            report["schedule_quality"] = schedule_quality
            validate_schedule_continuity(cur, raw_source, schedule_quality, start, end, leagues)
            if assess_only:
                report.update({
                    "assessed_only": True, "published": False, "stage": "assessment_complete",
                    "accepted_fixture_ids": [int(row["id"]) for row in valid_schedule],
                })
                return report
            report["stage"] = "history_validation"
            def read_metrics_history():
                history = all_completed_fixtures(cur, leagues)
                eligible, duplicates = reconcile_duplicate_fixtures(history, scope="completed_history")
                return history, eligible, duplicates

            history_result, history_error = optional_component_operation(
                cur, "metrics_history", read_metrics_history, enabled=allow_degraded,
            )
            if history_error:
                raw_completed, completed, completed_suppressions = [], [], []
                unavailable_components["metrics"] = history_error
            else:
                raw_completed, completed, completed_suppressions = history_result
            report["duplicate_fixture_suppressions"] = {
                "schedule": schedule_suppressions,
                "completed_history": completed_suppressions,
            }
            semantic_fingerprint = semantic_projection_fingerprint(
                valid_schedule,
                completed,
                start,
                end,
                leagues,
                schedule_quality=schedule_quality,
                metrics_history_state="unavailable" if history_error else "ready",
            )
            report["semantic_projection_fingerprint"] = semantic_fingerprint
            current_release_id, stored_fingerprint = current_publication_semantic_state(cur)
            if (current_release_id and not unavailable_components
                    and not current_has_unavailable_components(current_publication)
                    and fingerprints_match(stored_fingerprint, semantic_fingerprint)):
                try:
                    validate_schedule_projection(cur, valid_schedule, current_release_id)
                    projection_counts = validate_release_components(
                        cur,
                        current_release_id,
                        [int(row["id"]) for row in valid_schedule],
                    )
                    require_matching_receipt(cur, current_release_id)
                except RuntimeError as error:
                    report["semantic_noop_rejected_reason"] = str(error)
                else:
                    report["delivery_components"] = component_manifest(projection_counts)
                    record_verified_noop(
                        cur,
                        current_release_id,
                        start,
                        end,
                        len(raw_source),
                        len(completed),
                        semantic_fingerprint,
                        source_freshness,
                        projection_counts,
                        pin_expires_at,
                        report,
                    )
                    conn.commit()
                    return report

            # A missing, incompatible, or changed fingerprint preserves the
            # complete atomic publication path.
            release_id = create_release(cur, start, end, {
                "schedule_quality": schedule_quality,
                "last_source_freshness_evidence": source_freshness,
            })
            report["release_id"] = release_id
        # Keep the build marker durable so a failed build can be marked failed
        # after its data transaction is rolled back. The source rows above stay
        # in memory and came from one repeatable-read snapshot.
        conn.commit()

        with conn.cursor() as cur:
            report["stage"] = "schedule_write"
            schedule_run = start_run(cur, "schedule", start, end, release_id)
            rejected_cups = sum(row["league_id"] in EXCLUDED_CUPS for row in raw_source)
            schedule_written = upsert_schedule(cur, valid_schedule, start, end, release_id)
            validate_schedule_projection(cur, valid_schedule, release_id)
            finish_run(cur, schedule_run, "succeeded", {
                "rows_read": len(raw_source), "rows_written": schedule_written,
                "rows_rejected": len(raw_source) - len(valid_schedule), "rejected_cup_rows": rejected_cups,
                "duplicate_rows_suppressed": len(schedule_suppressions),
                "source_watermark": max((row["starting_at"] for row in raw_source), default=None),
                "schedule_quality": schedule_quality,
            })
            report["components"]["schedule"] = {
                "component_state": "ready",
                "rows_read": len(raw_source),
                "rows_written": schedule_written,
                "rejected_cup_rows": rejected_cups,
                "duplicate_rows_suppressed": len(schedule_suppressions),
                "rows_rejected": schedule_quality["quarantined_rows"] + schedule_quality["suppressed_rows"],
                "schedule_quality": schedule_quality,
            }
            report["stage"] = "metrics_write"
            metrics_run = start_run(cur, "metrics", start, end, release_id)
            metrics_error = unavailable_components.get("metrics")
            metrics_result = None
            if metrics_error is None:
                metrics_result, metrics_error = optional_component_operation(
                    cur, "metrics", lambda: write_metrics(cur, valid_schedule, completed, release_id),
                    enabled=allow_degraded,
                )
            if metrics_error:
                unavailable_components["metrics"] = metrics_error
                metrics_stats = {**metrics_error, "rows_read": len(raw_completed), "rows_written": 0}
                finish_run(cur, metrics_run, "failed", metrics_stats, metrics_error["error_message"])
            else:
                metrics_written, metrics_coverage = metrics_result
                metrics_stats = {
                    "component_state": "ready", "rows_read": len(raw_completed), "rows_written": metrics_written,
                    "rows_missing": metrics_coverage["venue_none"], "coverage": metrics_coverage,
                    "duplicate_rows_suppressed": len(completed_suppressions),
                }
                finish_run(cur, metrics_run, "succeeded", metrics_stats)
            report["components"]["metrics"] = metrics_stats

            report["stage"] = "odds_write"
            odds_run = start_run(cur, "odds", start, end, release_id)
            odds_rows_read = 0
            def publish_odds_component():
                nonlocal odds_rows_read
                rows = source_odds(cur, [int(row["id"]) for row in valid_schedule], release_id)
                odds_rows_read = len(rows)
                written = write_odds(cur, rows, release_id)
                return {"component_state": "ready", "rows_read": len(rows), "rows_written": written}

            odds_stats, odds_error = optional_component_operation(
                cur, "odds", publish_odds_component, enabled=allow_degraded,
            )
            if odds_error:
                unavailable_components["odds"] = odds_error
                odds_stats = {**odds_error, "rows_read": odds_rows_read, "rows_written": 0}
                finish_run(cur, odds_run, "failed", odds_stats, odds_error["error_message"])
            else:
                finish_run(cur, odds_run, "succeeded", odds_stats)
            report["components"]["odds"] = odds_stats
            report["stage"] = "release_validation"
            counts = validate_release_components(
                cur,
                release_id,
                [int(row["id"]) for row in valid_schedule],
                unavailable_components,
            )
            report["delivery_components"] = component_manifest(counts, unavailable_components)
            source_watermark = max((row["starting_at"] for row in raw_source), default=None)
            report["stage"] = "publication"
            finalize_release(
                conn,
                cur,
                release_id,
                counts,
                source_watermark,
                report,
                semantic_fingerprint,
                pin_expires_at,
                source_freshness,
            )
            report["stage"] = "complete"
    except Exception as error:
        conn.rollback()
        if hasattr(error, "schedule_quality"):
            report["schedule_quality"] = error.schedule_quality
        report.update({"published": False, "error_class": type(error).__name__, "error": str(error)})
        error.fixture_delivery_report = report
        if not assess_only:
            try:
                fail_release(release_id, str(error), report)
            except Exception:
                LOG.exception("could not mark fixture delivery release %s failed", release_id)
        LOG.exception("fixtures delivery refresh failed")
        raise
    finally:
        conn.close()
    return report


def main() -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    args = build_parser().parse_args()
    report: dict[str, Any] = {}
    try:
        report = run(args)
    except Exception as error:
        report = getattr(error, "fixture_delivery_report", {
            "published": False, "stage": "connection_or_preflight",
            "error_class": type(error).__name__, "error": str(error),
        })
        raise
    finally:
        if args.report_out:
            try:
                with open(args.report_out, "w", encoding="utf-8") as handle:
                    json.dump(report, handle, indent=2, default=str)
            except Exception:
                LOG.exception("could not persist fixture delivery report")
    if report.get("skipped"):
        if report.get("skip_reason") == "no_pending_source_revision":
            return 3
        LOG.info("fixtures delivery refresh skipped: %s", json.dumps(report, default=str))
        return 2
    LOG.info("fixtures delivery refresh complete: %s", json.dumps(report, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
