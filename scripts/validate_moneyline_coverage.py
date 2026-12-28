#!/usr/bin/env python3
"""
Validate complete moneyline coverage for upcoming visible fixtures in Supabase.

This script is intended to run after odds ingest. It checks the same class of
home/draw/away prices the fixtures page needs and fails when a league drops
below a configured coverage threshold inside the user-facing window.
"""

from __future__ import annotations

import argparse
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import psycopg2
from psycopg2.extras import RealDictCursor

try:
    from scripts.fixture_placeholder_policy import MAX_EVIDENCE_AGE, POLICY_VERSION
except ModuleNotFoundError:  # Direct execution as scripts/validate_moneyline_coverage.py.
    from fixture_placeholder_policy import MAX_EVIDENCE_AGE, POLICY_VERSION


MONEYLINE_MARKET_KEYS = [
    "moneyline",
    "match_result",
    "match_winner",
    "match_winner_90",
    "match_winner_90_min",
    "full_time_result",
    "full_time_result_90",
    "1x2",
    "home_draw_away",
]

HIDDEN_FIXTURE_STATUSES = [
    "POST",
    "POSTP",
    "POSTPONED",
    "CANCL",
    "CANCELLED",
    "CANCELED",
    "ABANDONED",
    "SUSPENDED",
    "INTERRUPTED",
]

DEFAULT_EXCLUDED_LEAGUE_IDS = {24, 27, 109, 307, 390, 570}


def load_excluded_league_ids() -> List[int]:
    """Return competitions excluded from paid Odds-API ingestion."""
    path = Path(__file__).resolve().parent.parent / "config" / "odds_api_sync_excluded_leagues.json"
    if not path.exists():
        return sorted(DEFAULT_EXCLUDED_LEAGUE_IDS)
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise SystemExit(f"Expected a JSON array in {path}")
    return sorted({int(value) for value in raw})


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def get_db_url() -> str:
    db_url = os.environ.get("SUPABASE_DB_URL") or os.environ.get("SUPABASE_DB_URL_SESSION")
    if db_url:
        return db_url
    fallback = Path("/tmp/supabase_db_url")
    if fallback.exists():
        return fallback.read_text(encoding="utf-8").strip()
    raise SystemExit("Missing SUPABASE_DB_URL (or /tmp/supabase_db_url)")


def parse_league_ids(raw: str) -> List[int]:
    return [int(value) for value in raw.split(",") if value.strip()]


def parse_report_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def p3_placeholder_candidates(
    report_path: str, now: datetime, max_age_hours: float
) -> List[Dict[str, object]]:
    """Return only exclusions certified by a fresh, complete P3 scope report.

    The coverage query separately rechecks the current public fixture flags,
    status, scores, and observation age. A report alone cannot exclude a row.
    """
    try:
        report = json.loads(Path(report_path).read_text(encoding="utf-8"))
        generated = parse_report_timestamp(report.get("generated_at"))
        scope = report.get("fixture_eligibility")
        if not isinstance(scope, dict) or scope.get("policy_version") != POLICY_VERSION:
            return []
        if not isinstance(scope.get("scope_sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", scope["scope_sha256"]):
            return []
        if generated is None or not timedelta(0) <= now - generated <= timedelta(hours=max_age_hours):
            return []
        eligible = scope.get("eligible_fixture_ids")
        rows = report.get("moneyline_coverage")
        excluded = scope.get("excluded")
        if not isinstance(eligible, list) or not isinstance(rows, list) or not isinstance(excluded, list):
            return []
        eligible_ids = {value for value in eligible if type(value) is int and value > 0}
        evidenced_ids = {
            row.get("fixture_id") for row in rows if isinstance(row, dict)
            and type(row.get("fixture_id")) is int and row["fixture_id"] > 0
        }
        if len(eligible_ids) != len(eligible) or len(evidenced_ids) != len(rows) or eligible_ids != evidenced_ids:
            return []
        candidates: List[Dict[str, object]] = []
        seen: set[int] = set()
        for row in excluded:
            if not isinstance(row, dict) or row.get("reason") != "fresh_provider_placeholder":
                return []
            fixture_id, league_id = row.get("fixture_id"), row.get("league_id")
            observed = parse_report_timestamp(row.get("provider_observed_at"))
            if (
                type(fixture_id) is not int or fixture_id <= 0 or
                type(league_id) is not int or league_id <= 0 or
                fixture_id in seen or fixture_id in eligible_ids or
                observed is None or not timedelta(0) <= now - observed <= MAX_EVIDENCE_AGE
            ):
                return []
            seen.add(fixture_id)
            candidates.append({
                "fixture_id": fixture_id,
                "league_id": league_id,
                "provider_observed_at": observed.isoformat(),
                "report_generated_at": generated.isoformat(),
                "scope_sha256": scope["scope_sha256"],
                "policy_version": POLICY_VERSION,
            })
        return candidates
    except (OSError, ValueError, TypeError, AttributeError, OverflowError):
        return []


def load_provider_evidence(
    report_paths: List[str],
    max_age_hours: float,
    now: datetime | None = None,
    held_ids: set[int] | None = None,
) -> Tuple[Dict[int, Dict[str, object]], List[str]]:
    """Load fresh, compact per-fixture evidence emitted by sync_odds.py.

    Evidence is intentionally fail-closed.  A validator must never turn an
    absent, malformed, stale, or conflicting report into an accepted provider
    gap.  When multiple reports contain a fixture, the newest report wins only
    when the evidence is identical; conflicting observations are rejected.
    """
    evidence_by_fixture: Dict[int, Dict[str, object]] = {}
    errors: List[str] = []
    observed_at = now or datetime.now(timezone.utc)
    if observed_at.tzinfo is None:
        observed_at = observed_at.replace(tzinfo=timezone.utc)
    observed_at = observed_at.astimezone(timezone.utc)

    for raw_path in report_paths:
        path = Path(raw_path)
        if not path.exists():
            errors.append(f"provider evidence report is missing: {path}")
            continue
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"provider evidence report cannot be read: {path}: {exc}")
            continue
        if not isinstance(report, dict):
            errors.append(f"provider evidence report is not an object: {path}")
            continue

        generated_at = parse_report_timestamp(report.get("generated_at"))
        if generated_at is None:
            errors.append(f"provider evidence report has no valid generated_at: {path}")
            continue
        age_hours = (observed_at - generated_at).total_seconds() / 3600
        if age_hours > max_age_hours:
            errors.append(
                f"provider evidence report is stale ({age_hours:.2f}h > {max_age_hours:.2f}h): {path}"
            )
            continue
        if age_hours < -0.25:
            errors.append(f"provider evidence report is from the future: {path}")
            continue

        rows = report.get("moneyline_coverage")
        if not isinstance(rows, list):
            errors.append(f"provider evidence report has no moneyline_coverage array: {path}")
            continue

        for row in rows:
            if not isinstance(row, dict):
                errors.append(f"provider evidence report contains a non-object row: {path}")
                continue
            try:
                fixture_id = int(row["fixture_id"])
            except (KeyError, TypeError, ValueError):
                errors.append(f"provider evidence row has no valid fixture_id: {path}")
                continue
            if fixture_id <= 0:
                errors.append(f"provider evidence row has invalid fixture_id={fixture_id}: {path}")
                continue

            # Held fixtures cannot be priced. A stale overlapping lane must
            # neither supply a quote nor veto a newer explicit withdrawal.
            if held_ids and fixture_id in held_ids:
                continue
            normalized = dict(row)
            normalized["fixture_id"] = fixture_id
            normalized["_generated_at"] = generated_at.isoformat()
            normalized["_report_path"] = str(path)
            existing = evidence_by_fixture.get(fixture_id)
            if existing is None:
                evidence_by_fixture[fixture_id] = normalized
                continue

            comparable_existing = {
                key: value
                for key, value in existing.items()
                if not key.startswith("_")
            }
            comparable_new = {
                key: value
                for key, value in normalized.items()
                if not key.startswith("_")
            }
            if comparable_existing != comparable_new:
                errors.append(
                    f"conflicting provider evidence for fixture {fixture_id}: "
                    f"{existing.get('_report_path')} vs {path}"
                )
                evidence_by_fixture.pop(fixture_id, None)
                continue

            existing_generated = parse_report_timestamp(existing.get("_generated_at"))
            if existing_generated is None or generated_at > existing_generated:
                evidence_by_fixture[fixture_id] = normalized

    return evidence_by_fixture, errors


def fetch_league_coverage(
    conn,
    league_ids: List[int],
    days_forward: int,
    min_price: float,
    max_price: float,
    placeholder_candidates: List[Dict[str, object]] | None = None,
    fixture_source: str = "public",
    identity_conflicts: List[Dict[str, object]] | None = None,
) -> List[Dict[str, object]]:
    # Only these fixed SQL identifiers may enter the query. The Operations view
    # exposes the same timestamped provider fields to its restricted reader.
    fixture_table, fixture_id_column = {
        "public": ("public.fixtures", "f.id"),
        "operations": ("operations.fixture_schedule_source_evidence", "f.fixture_id"),
    }[fixture_source]
    excluded_league_ids = load_excluded_league_ids()
    league_ids = [league_id for league_id in league_ids if league_id not in excluded_league_ids]
    league_filter = ""
    params: List[object] = [f"{days_forward} days"]
    if league_ids:
        league_filter = "and f.league_id = any(%s)"
        params.append(league_ids)

    params.extend(
        [
            excluded_league_ids,
            HIDDEN_FIXTURE_STATUSES,
            HIDDEN_FIXTURE_STATUSES,
            [row["fixture_id"] for row in (placeholder_candidates or [])],
            [row["league_id"] for row in (placeholder_candidates or [])],
            [row["fixture_id"] for row in (identity_conflicts or [])],
            [row["league_id"] for row in (identity_conflicts or [])],
            [row["source_starting_at"] for row in (identity_conflicts or [])],
            [row.get("schedule_hold") is True for row in (identity_conflicts or [])],
            [row.get("near_hold") is True for row in (identity_conflicts or [])],
            min_price,
            max_price,
            min_price,
            max_price,
            MONEYLINE_MARKET_KEYS,
        ]
    )

    query = f"""
with visible_fixtures as (
  select
    {fixture_id_column} as id,
    f.league_id,
    f.starting_at,
    f.home_team_id,
    f.away_team_id
  from {fixture_table} f
  where f.starting_at >= (now() at time zone 'utc')
    and f.starting_at < (now() at time zone 'utc') + interval %s
    {league_filter}
    and f.league_id <> all(%s)
    and upper(regexp_replace(coalesce(f.status, ''), '[^A-Z0-9]+', '_', 'g')) <> all(%s)
    and upper(regexp_replace(coalesce(f.status_code, ''), '[^A-Z0-9]+', '_', 'g')) <> all(%s)
    and not exists (
      select 1
      from unnest(%s::bigint[], %s::bigint[]) as certified(fixture_id, league_id)
      where certified.fixture_id = {fixture_id_column} and certified.league_id = f.league_id
        and f.provider_placeholder is true
        and f.provider_participant_placeholder is true
        and f.provider_observed_at between statement_timestamp() - interval '{int(MAX_EVIDENCE_AGE.total_seconds())} seconds' and statement_timestamp()
        and f.starting_at > statement_timestamp()
        and upper(regexp_replace(coalesce(f.status, ''), '[^A-Z0-9]+', '_', 'g')) = 'NS'
        and upper(regexp_replace(coalesce(f.status_code, ''), '[^A-Z0-9]+', '_', 'g')) = 'NS'
        and f.home_score is null and f.away_score is null
        and f.home_ht_score is null and f.away_ht_score is null
    )
    and not exists (
      select 1
      from unnest(%s::bigint[], %s::bigint[], %s::timestamptz[], %s::boolean[], %s::boolean[])
        as conflict(fixture_id, league_id, source_starting_at, schedule_hold, near_hold)
      where conflict.fixture_id = {fixture_id_column}
        and conflict.league_id = f.league_id
        and (conflict.near_hold or (
          conflict.source_starting_at = f.starting_at
          and (f.status = 'NS' or (conflict.schedule_hold and f.status in ('SCHEDULED','TBA')))
          and (f.status_code = 'NS' or (conflict.schedule_hold and f.status_code in ('SCHEDULED','TBA')))
        ))
        and f.home_score is null and f.away_score is null
        and f.home_ht_score is null and f.away_ht_score is null
    )
), moneyline_by_fixture as (
  select
    o.fixture_id,
    bool_or(
      o.participant_type = 'team'
      and o.participant_id = vf.home_team_id
      and o.price_decimal > %s
      and o.price_decimal <= %s
    ) as has_home,
    bool_or(
      o.participant_type = 'team'
      and o.participant_id = vf.away_team_id
      and o.price_decimal > %s
      and o.price_decimal <= %s
    ) as has_away,
    bool_or(
      (
        coalesce(o.participant_type, 'match') = 'match'
        and lower(regexp_replace(coalesce(o.selection_key, ''), '[^a-z0-9]+', '_', 'g')) in ('draw', 'x')
      )
      or lower(coalesce(o.selection_key, '')) like '%%draw%%'
    ) as has_draw
  from public.odds_outcomes o
  join visible_fixtures vf on vf.id = o.fixture_id
  where o.market_key = any(%s)
  group by o.fixture_id
), fixture_coverage as (
  select
    vf.league_id,
    vf.id as fixture_id,
    vf.starting_at,
    coalesce(m.has_home, false) as has_home,
    coalesce(m.has_draw, false) as has_draw,
    coalesce(m.has_away, false) as has_away,
    (
      coalesce(m.has_home, false)
      and coalesce(m.has_draw, false)
      and coalesce(m.has_away, false)
    ) as has_complete_moneyline
  from visible_fixtures vf
  left join moneyline_by_fixture m on m.fixture_id = vf.id
)
select
  league_id,
  count(*)::bigint as fixtures_in_window,
  count(*) filter (where has_complete_moneyline)::bigint as fixtures_with_complete_moneyline,
  coalesce(
    round(
      100.0 * count(*) filter (where has_complete_moneyline)
      / nullif(count(*), 0),
      2
    ),
    0
  ) as coverage_pct,
  coalesce(
    array_agg(fixture_id order by starting_at) filter (where not has_complete_moneyline),
    array[]::bigint[]
  ) as missing_fixture_ids,
  min(starting_at) filter (where not has_complete_moneyline) as first_missing_starting_at
from fixture_coverage
group by league_id
order by league_id;
"""

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query, params)
        rows = cur.fetchall()

    normalized: List[Dict[str, object]] = []
    for row in rows:
        missing_fixture_ids = [int(value) for value in (row.get("missing_fixture_ids") or [])]
        first_missing = row.get("first_missing_starting_at")
        normalized.append(
            {
                "league_id": int(row["league_id"]),
                "fixtures_in_window": int(row["fixtures_in_window"] or 0),
                "fixtures_with_complete_moneyline": int(row["fixtures_with_complete_moneyline"] or 0),
                "coverage_pct": float(row["coverage_pct"] or 0),
                "missing_fixture_ids": missing_fixture_ids,
                "first_missing_starting_at": first_missing.isoformat() if first_missing else None,
            }
        )
    return normalized


def read_active_identity_conflicts(conn, fixture_source: str) -> List[Dict[str, object]]:
    view = {
        "public": "public.fixture_odds_active_conflicts",
        "operations": "operations.fixture_odds_identity_conflict_evidence",
    }[fixture_source]
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            f"select fixture_id, league_id, source_starting_at from {view} order by fixture_id"
        )
        return [dict(row) for row in cur.fetchall()]


def evaluate_failures(leagues: List[Dict[str, object]], fail_below_pct: float) -> List[Dict[str, object]]:
    failures: List[Dict[str, object]] = []
    for league in leagues:
        fixtures_in_window = int(league.get("fixtures_in_window") or 0)
        coverage_pct = float(league.get("coverage_pct") or 0)
        if fixtures_in_window == 0:
            continue
        if coverage_pct + 1e-9 < fail_below_pct:
            failures.append(
                {
                    "league_id": int(league["league_id"]),
                    "fixtures_in_window": fixtures_in_window,
                    "fixtures_with_complete_moneyline": int(
                        league.get("fixtures_with_complete_moneyline") or 0
                    ),
                    "coverage_pct": coverage_pct,
                    "missing_fixture_ids": list(league.get("missing_fixture_ids") or []),
                    "first_missing_starting_at": league.get("first_missing_starting_at"),
                }
            )
    return failures


def validation_succeeded(
    failures: List[Dict[str, object]],
    provider_evidence_errors: List[str],
) -> bool:
    """Return whether the coverage assertion passed.

    Provider reports are additive evidence sources.  A stale or malformed
    supplemental report must not overturn a complete database result or fresh
    evidence from another report.  Missing evidence for a genuinely missing
    fixture is still fail-closed because ``evaluate_provider_aware_failures``
    records that fixture in ``failures`` and ``unresolved``.
    """
    del provider_evidence_errors
    return len(failures) == 0


def is_valid_date_scoped_provider_event_probe(row: Dict[str, object]) -> bool:
    probe = row.get("provider_event_probe")
    if not isinstance(probe, dict):
        return False
    if probe.get("endpoint") != "events" or probe.get("response_status") != "ok":
        return False
    if not isinstance(probe.get("from"), str) or not isinstance(probe.get("to"), str):
        return False
    events_returned = probe.get("events_returned")
    return isinstance(events_returned, int) and events_returned >= 0


def is_explicit_empty_provider_event_feed(row: Dict[str, object]) -> bool:
    """Return whether a row proves a successful empty event-day probe.

    An empty bulk response is not enough to explain a missing fixture: it can
    also be caused by an invalid league mapping or by a request that did not
    cover the fixture date.  The sync producer must therefore emit the
    date-scoped probe metadata, and this validator checks that shape strictly
    before accepting the row as a provider gap.
    """
    if row.get("matching_status") != "provider_gap":
        return False
    if row.get("provider_gap_reason") != "no_events_for_fixture_date":
        return False
    if row.get("provider_event_feed_status") != "empty":
        return False
    return is_valid_date_scoped_provider_event_probe(row) and row["provider_event_probe"].get("events_returned") == 0


def is_explicit_nonmatching_provider_event_feed(row: Dict[str, object]) -> bool:
    """Return whether a successful non-empty probe found no event for a fixture.

    New sync reports mark this as ``provider_gap`` with a dedicated reason.
    Accept the older ``unmatched`` shape as a compatibility path while those
    reports age out. The empty candidate/event fields are required so an
    incomplete or contradictory evidence row still fails closed.
    """
    matching_status = row.get("matching_status")
    if matching_status == "provider_gap":
        if row.get("provider_gap_reason") != "no_matching_event_for_fixture_date":
            return False
    elif matching_status == "unmatched":
        if row.get("provider_gap_reason") not in (None, ""):
            return False
    else:
        return False
    if row.get("provider_event_feed_status") != "non_empty":
        return False
    if row.get("event_id") is not None:
        return False
    candidate_event_ids = row.get("candidate_event_ids")
    if not isinstance(candidate_event_ids, list) or candidate_event_ids:
        return False
    if not is_valid_date_scoped_provider_event_probe(row):
        return False
    return row["provider_event_probe"].get("events_returned", 0) > 0


def classify_provider_evidence(
    fixture_id: int,
    evidence: Dict[int, Dict[str, object]],
) -> Tuple[str, str, Dict[str, object] | None]:
    """Classify one database-missing fixture using provider facts.

    A matched event with a valid odds response and zero usable supported
    moneyline bookmakers, a successful empty date-scoped event probe, or a
    successful non-empty date-scoped probe with no matching event is an
    accepted provider gap. Missing/invalid probe evidence and matched events
    with usable odds remain hard failure categories.
    """
    row = evidence.get(fixture_id)
    if row is None:
        return (
            "EVIDENCE_MISSING",
            "no fresh provider evidence was supplied for this fixture",
            None,
        )
    if row.get("matching_status") == "provider_gap":
        if is_explicit_empty_provider_event_feed(row):
            return (
                "PROVIDER_GAP",
                "the provider returned a valid empty event feed for the fixture's UTC calendar date",
                row,
            )
        if is_explicit_nonmatching_provider_event_feed(row):
            return (
                "PROVIDER_GAP",
                "the provider returned a valid event feed but no event matched this fixture for its UTC calendar date",
                row,
            )
        return (
            "EVIDENCE_INVALID",
            "provider-gap evidence did not contain a valid empty date-scoped event probe",
            row,
        )
    if is_explicit_nonmatching_provider_event_feed(row):
        return (
            "PROVIDER_GAP",
            "the provider returned a valid event feed but no event matched this fixture for its UTC calendar date",
            row,
        )
    if row.get("matching_status") != "matched":
        return (
            "UPSTREAM_UNMATCHED",
            "the canonical provider run did not match an upstream event to this fixture",
            row,
        )
    try:
        event_id = int(row.get("event_id"))
    except (TypeError, ValueError):
        return (
            "EVIDENCE_INVALID",
            "matched provider evidence did not contain a valid event_id",
            row,
        )
    if event_id <= 0:
        return (
            "EVIDENCE_INVALID",
            "matched provider evidence did not contain a positive event_id",
            row,
        )
    response_status = row.get("odds_response_status")
    if response_status == "empty":
        return (
            "PROVIDER_GAP",
            "the provider returned a valid odds response that contained no payload for the matched event",
            row,
        )
    if response_status != "received":
        return (
            "ODDS_RESPONSE_INCOMPLETE",
            "the matched event did not have a valid, returned odds response",
            row,
        )
    supported = row.get("supported_moneyline_bookmakers")
    if not isinstance(supported, list) or not all(isinstance(value, str) for value in supported):
        return (
            "EVIDENCE_INVALID",
            "provider evidence did not contain a supported_moneyline_bookmakers list",
            row,
        )
    if supported:
        return (
            "PIPELINE_FAILURE",
            "the provider returned usable supported moneyline odds but the database is incomplete",
            row,
        )
    return (
        "PROVIDER_GAP",
        "the provider returned a valid event response with no usable supported moneyline odds",
        row,
    )


def evaluate_provider_aware_failures(
    leagues: List[Dict[str, object]],
    evidence: Dict[int, Dict[str, object]],
    fail_below_pct: float,
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]], List[Dict[str, object]], List[Dict[str, object]]]:
    """Evaluate coverage while preserving hard failures and provider gaps."""
    failures: List[Dict[str, object]] = []
    provider_gaps: List[Dict[str, object]] = []
    pipeline_failures: List[Dict[str, object]] = []
    unresolved: List[Dict[str, object]] = []

    for league in leagues:
        fixtures_in_window = int(league.get("fixtures_in_window") or 0)
        if fixtures_in_window == 0:
            continue
        missing_fixture_ids = [int(value) for value in (league.get("missing_fixture_ids") or [])]
        hard_missing: List[int] = []
        provider_gap_ids: List[int] = []
        for fixture_id in missing_fixture_ids:
            classification, reason, row = classify_provider_evidence(fixture_id, evidence)
            audit = {
                "fixture_id": fixture_id,
                "league_id": int(league["league_id"]),
                "classification": classification,
                "reason": reason,
                "evidence": row,
            }
            if classification == "PROVIDER_GAP":
                provider_gap_ids.append(fixture_id)
                provider_gaps.append(audit)
            else:
                hard_missing.append(fixture_id)
                if classification == "PIPELINE_FAILURE":
                    pipeline_failures.append(audit)
                else:
                    unresolved.append(audit)

        effective_complete = fixtures_in_window - len(hard_missing)
        effective_coverage = 100.0 * effective_complete / fixtures_in_window
        if effective_coverage + 1e-9 < fail_below_pct:
            failures.append(
                {
                    "league_id": int(league["league_id"]),
                    "fixtures_in_window": fixtures_in_window,
                    "fixtures_with_complete_moneyline": int(
                        league.get("fixtures_with_complete_moneyline") or 0
                    ),
                    "coverage_pct": float(league.get("coverage_pct") or 0),
                    "effective_coverage_pct": effective_coverage,
                    "missing_fixture_ids": hard_missing,
                    "provider_gap_fixture_ids": provider_gap_ids,
                    "first_missing_starting_at": league.get("first_missing_starting_at"),
                }
            )

    return failures, provider_gaps, pipeline_failures, unresolved


def build_markdown_report(report: Dict[str, object]) -> str:
    lines = [
        "# Moneyline Coverage Report",
        "",
        f"Generated: {report['generated_at']}",
        f"Days forward: {report['days_forward']}",
        f"Fail below coverage %: {report['fail_below_pct']}",
        f"Provider evidence: {'enabled' if report.get('provider_evidence_enabled') else 'not supplied (strict database-only mode)'}",
        f"Status: {'PASS' if report['ok'] else 'FAIL'}",
        "",
        "| League | Fixtures | Complete moneyline | Coverage % | Effective % | Missing fixture IDs |",
        "|---|---:|---:|---:|---:|---|",
    ]
    for league in report["leagues"]:
        missing_fixture_ids = ", ".join(str(value) for value in league["missing_fixture_ids"]) or "-"
        lines.append(
            f"| {league['league_id']} | {league['fixtures_in_window']} | "
            f"{league['fixtures_with_complete_moneyline']} | {league['coverage_pct']:.2f} | "
            f"{float(league.get('effective_coverage_pct', league['coverage_pct'])):.2f} | "
            f"{missing_fixture_ids} |"
        )
    if report["failures"]:
        lines.extend(["", "## Failures", ""])
        for failure in report["failures"]:
            lines.append(
                f"- League {failure['league_id']}: "
                f"{failure['fixtures_with_complete_moneyline']}/{failure['fixtures_in_window']} "
                f"fixtures with complete moneyline "
                f"({failure['coverage_pct']:.2f}%)."
            )
    if report.get("provider_gaps"):
        lines.extend(["", "## Accepted provider gaps", ""])
        for gap in report["provider_gaps"]:
            lines.append(f"- Fixture {gap['fixture_id']} in league {gap['league_id']}: {gap['reason']}.")
    if report.get("unresolved"):
        lines.extend(["", "## Unresolved evidence", ""])
        for item in report["unresolved"]:
            lines.append(f"- Fixture {item['fixture_id']} in league {item['league_id']}: {item['reason']}.")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--leagues", default="")
    parser.add_argument(
        "--days-forward",
        type=int,
        default=int(os.environ.get("MONEYLINE_COVERAGE_DAYS_FORWARD", "7")),
    )
    parser.add_argument(
        "--fail-below-pct",
        type=float,
        default=float(os.environ.get("MONEYLINE_COVERAGE_MIN_PCT", "100")),
    )
    parser.add_argument("--out-json", default="")
    parser.add_argument("--out-md", default="")
    parser.add_argument(
        "--fixture-source",
        choices=("public", "operations"),
        default="public",
        help="Use the restricted Operations fixture evidence view when run by its reader.",
    )
    parser.add_argument(
        "--provider-report",
        action="append",
        default=[],
        help="Fresh sync_odds JSON evidence report; may be supplied more than once.",
    )
    parser.add_argument(
        "--provider-report-max-age-hours",
        type=float,
        default=float(os.environ.get("MONEYLINE_PROVIDER_REPORT_MAX_AGE_HOURS", "6")),
    )
    args = parser.parse_args()

    db_url = get_db_url()
    league_ids = parse_league_ids(args.leagues)
    excluded_league_ids = load_excluded_league_ids()
    league_ids = [league_id for league_id in league_ids if league_id not in excluded_league_ids]
    min_price = float(os.environ.get("ODDS_MIN_PRICE", "1.0"))
    max_price = float(os.environ.get("ODDS_MAX_PRICE", "500"))

    observed_at = datetime.now(timezone.utc)
    placeholder_candidates: List[Dict[str, object]] = []
    for report_path in args.provider_report:
        placeholder_candidates = p3_placeholder_candidates(
            report_path, observed_at, args.provider_report_max_age_hours
        )
        if placeholder_candidates:
            break

    conn = psycopg2.connect(db_url)
    try:
        identity_conflicts = read_active_identity_conflicts(conn, args.fixture_source)
        leagues = fetch_league_coverage(
            conn, league_ids, args.days_forward, min_price, max_price,
            placeholder_candidates, fixture_source=args.fixture_source,
            identity_conflicts=identity_conflicts,
        )
    finally:
        conn.close()

    provider_evidence_enabled = bool(args.provider_report)
    provider_evidence: Dict[int, Dict[str, object]] = {}
    provider_evidence_errors: List[str] = []
    provider_gaps: List[Dict[str, object]] = []
    provider_pipeline_failures: List[Dict[str, object]] = []
    unresolved: List[Dict[str, object]] = []
    if provider_evidence_enabled:
        provider_evidence, provider_evidence_errors = load_provider_evidence(
            args.provider_report,
            args.provider_report_max_age_hours,
        )
        (
            failures,
            provider_gaps,
            provider_pipeline_failures,
            unresolved,
        ) = evaluate_provider_aware_failures(
            leagues,
            provider_evidence,
            args.fail_below_pct,
        )
    else:
        failures = evaluate_failures(leagues, args.fail_below_pct)

    ok = validation_succeeded(failures, provider_evidence_errors)
    report = {
        "generated_at": utc_now_iso(),
        "days_forward": args.days_forward,
        "fail_below_pct": args.fail_below_pct,
        "league_ids": league_ids,
        "excluded_league_ids": excluded_league_ids,
        "leagues": leagues,
        "failures": failures,
        "provider_evidence_enabled": provider_evidence_enabled,
        "provider_report_paths": args.provider_report,
        "provider_report_max_age_hours": args.provider_report_max_age_hours,
        "placeholder_exclusion_candidates": placeholder_candidates,
        "identity_conflict_exclusion_ids": [row["fixture_id"] for row in identity_conflicts],
        "provider_evidence_fixture_count": len(provider_evidence),
        "provider_evidence_errors": provider_evidence_errors,
        "provider_gaps": provider_gaps,
        "provider_pipeline_failures": provider_pipeline_failures,
        "unresolved": unresolved,
        "ok": ok,
    }

    if args.out_json:
        Path(args.out_json).write_text(json.dumps(report, indent=2), encoding="utf-8")
    if args.out_md:
        Path(args.out_md).write_text(build_markdown_report(report), encoding="utf-8")

    if not ok:
        raise SystemExit("moneyline coverage validation failed")


if __name__ == "__main__":
    main()
