#!/usr/bin/env python3
"""Bounded, independently durable proof of complete fixture source export.

Complete retrieval certifies membership/identity and an initial core snapshot.
Audited status/score successors retain that retrieval's original expiry.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
from typing import Any
from uuid import uuid4

import psycopg2
from psycopg2.extras import Json

UTC = timezone.utc
VERSION = 1
MAX_ROWS = 20_000
MAX_DAYS = 62
MAX_LEAGUES = 64
MAX_WINDOW_EXIT_CHECKS = 8
SOURCE_JOB_IDS = {
    "primary": "run_p3_fixture_core_source",
    "fallback": "run_fixture_core_fallback_source",
}
REVISION_JOB_ID = "run_fixture_core_source_revision"
REVISION_WRITERS = {"fixture_core_export", "fixture_quarantine_recovery", "fixture_provider_postponement"}
SOURCE_UNVERIFIED_PREFIX = "fixture source generation is unverified: "
SOURCE_HASH_DRIFT = "source changed after generation verification"
IDENTITY_FIELDS = ("id", "league_id", "season_id", "starting_at", "home_team_id", "away_team_id")
CORE_FIELDS = (
    "id", "league_id", "season_id", "starting_at", "status", "status_code",
    "home_team_id", "away_team_id", "home_score", "away_score",
    "home_ht_score", "away_ht_score",
)
HIDDEN_STATUSES = {
    "POST", "POSTP", "POSTPONED", "CANCL", "CANCELLED", "CANCELED",
    "ABANDONED", "SUSPENDED", "INTERRUPTED",
}


def is_recoverable_source_drift_report(report: Any) -> bool:
    """Re-fetch complete source only for a publisher's verified hash mismatch."""
    if not isinstance(report, dict) or (
        report.get("published") is not False
        or report.get("stage") != "source_freshness"
        or report.get("error_class") != "RuntimeError"
    ):
        return False
    error = report.get("error")
    return (isinstance(error, str) and error.startswith(SOURCE_UNVERIFIED_PREFIX)
            and SOURCE_HASH_DRIFT in error.removeprefix(SOURCE_UNVERIFIED_PREFIX).split("; "))


def instant(value: Any) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC)


def bounds(start: str, end: str, leagues: list[int]) -> tuple[date, date, list[int]]:
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if not 0 < (last - first).days <= MAX_DAYS:
        raise ValueError("source generation interval is not bounded")
    if (not 0 < len(leagues) <= MAX_LEAGUES or len(set(leagues)) != len(leagues)
            or any(type(value) is not int or value <= 0 for value in leagues)):
        raise ValueError("source generation league scope is invalid")
    return first, last, sorted(leagues)


def core_snapshot(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], str]:
    if len(rows) > MAX_ROWS:
        raise ValueError("source generation exceeds the bounded row budget")
    normalized = []
    seen: set[int] = set()
    for row in sorted(rows, key=lambda item: item["id"]):
        if type(row.get("id")) is not int or row["id"] <= 0 or row["id"] in seen:
            raise ValueError("source generation has invalid or duplicate fixture IDs")
        seen.add(row["id"])
        item = {field: row.get(field) for field in CORE_FIELDS}
        item["starting_at"] = instant(item["starting_at"]).isoformat()
        normalized.append(item)
    encoded = json.dumps(normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return normalized, hashlib.sha256(encoded.encode()).hexdigest()


def identity_digest(rows: list[dict[str, Any]]) -> str:
    normalized, _ = core_snapshot(rows)
    encoded = json.dumps([{key: row[key] for key in IDENTITY_FIELDS} for row in normalized],
                         sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(encoded.encode()).hexdigest()


def lock_source_writes(cur, *, shared: bool = False) -> None:
    """Always before fixture/exclusion locks; publication only needs a shared fence."""
    function = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
    cur.execute("select current_setting('lock_timeout'),setting::integer from pg_settings where name='lock_timeout'", ())
    previous, previous_ms = cur.fetchone()
    bounded_ms = min(previous_ms, 5000) if previous_ms > 0 else 5000
    cur.execute("select set_config('lock_timeout',%s,true)", (f"{bounded_ms}ms",))
    # On failure the transaction is aborted and the caller rolls it back;
    # restoring here would mask the original lock error with an aborted-txn
    # error. A successful acquisition restores the caller's exact setting.
    cur.execute(f"select {function}(hashtextextended(%s,0))", ("fixture_core_source_revision_v1",))
    cur.execute("select set_config('lock_timeout',%s,true)", (previous,))


def dense_scopes(rows: list[dict[str, Any]], start: str, end: str, leagues: list[int]) -> list[dict[str, Any]]:
    first, last, allowed = bounds(start, end, leagues)
    counts: Counter = Counter()
    for row in rows:
        day = instant(row["starting_at"]).date()
        if row["league_id"] not in allowed or not first <= day < last:
            raise ValueError("source generation contains an out-of-scope fixture")
        counts[(row["league_id"], day)] += 1
    return [
        {"league_id": league, "fixture_date": (first + timedelta(days=offset)).isoformat(),
         "rows": counts[(league, first + timedelta(days=offset))]}
        for league in allowed for offset in range((last - first).days)
    ]


def validate_retrieval(proof: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(proof, dict) or proof.get("version") != VERSION or proof.get("complete") is not True:
        raise ValueError("complete provider fixture retrieval evidence is required")
    if proof.get("time_basis") != "UTC":
        raise ValueError("provider fixture retrieval must use UTC")
    first, last, leagues = bounds(proof["requested_start"], proof["requested_end"], proof["leagues"])
    ids = proof.get("fixture_ids")
    if (not isinstance(ids, list) or len(ids) > MAX_ROWS or len(ids) != len(set(ids))
            or any(type(value) is not int or value <= 0 for value in ids)):
        raise ValueError("provider fixture ID manifest is invalid")
    collections = proof.get("collections")
    if not isinstance(collections, list) or not collections:
        raise ValueError("provider pagination completion is missing")
    cursor = first
    total_rows = 0
    for item in sorted(collections, key=lambda value: value["requested_start"]):
        if (item.get("complete") is not True or type(item.get("page_count")) is not int
                or item["page_count"] < 1 or type(item.get("rows")) is not int or item["rows"] < 0):
            raise ValueError("provider pagination did not complete")
        if date.fromisoformat(item["requested_start"]) != cursor:
            raise ValueError("provider retrieval has a skipped or overlapping date chunk")
        cursor = date.fromisoformat(item["requested_end"])
        total_rows += item["rows"]
    if cursor != last or total_rows != len(ids):
        raise ValueError("provider retrieval coverage or row counts disagree")
    if instant(proof["completed_at"]) < instant(proof["started_at"]):
        raise ValueError("provider retrieval timestamps are reversed")
    return proof


def load_retrieval_report(path: str) -> dict[str, Any]:
    report = json.loads(Path(path).read_text(encoding="utf-8"))
    if report.get("refresh_only") is not True or report.get("errors"):
        raise ValueError("source generation requires a successful source-only refresh report")
    return validate_retrieval(report.get("fixture_source_retrieval"))


def read_source(cur, start: str, end: str, leagues: list[int]) -> list[dict[str, Any]]:
    bounds(start, end, leagues)
    cur.execute(
        "select " + ",".join(CORE_FIELDS) + " from public.fixtures "
        "where starting_at >= %s::date::timestamp at time zone 'UTC' "
        "and starting_at < %s::date::timestamp at time zone 'UTC' "
        "and league_id = any(%s) order by id limit %s",
        (start, end, leagues, MAX_ROWS + 1),
    )
    rows = [dict(zip(CORE_FIELDS, row)) for row in cur.fetchall()]
    if len(rows) > MAX_ROWS:
        raise ValueError("source read exceeded the bounded fixture budget")
    return rows


def unexplained_source_rows(rows, provider_ids):
    return [row for row in rows if row["id"] not in provider_ids and not {
        str(row.get(key) or "").upper() for key in ("status", "status_code")
    } & HIDDEN_STATUSES]


def confirm_window_exits(proof, rows, fetch_fixture, *, clock=lambda: datetime.now(UTC)):
    """Only exact provider-confirmed future kickoff changes may leave the source."""
    validate_retrieval(proof)
    missing = unexplained_source_rows(rows, set(proof["fixture_ids"]))
    if len(missing) > MAX_WINDOW_EXIT_CHECKS:
        raise ValueError("source window exit verification exceeds bounded fixture budget")
    confirmed = []
    for row in missing:
        old_at = instant(row["starting_at"])
        if (row["status"], row["status_code"]) != ("NS", "NS") or old_at <= clock() or any(
            row.get(field) is not None for field in ("home_score", "away_score", "home_ht_score", "away_ht_score")
        ):
            raise ValueError(f"unverified fixture source omission: {row['id']}")
        data = fetch_fixture(row["id"]) or {}
        participants = data.get("participants") or []
        matches = [((p.get("meta") or {}).get("location"), p.get("id")) for p in participants]
        try:
            new_at = instant(data["starting_at"])
        except (KeyError, TypeError, ValueError):
            new_at = None
        if (data.get("id"), data.get("league_id"), data.get("season_id")) != (
            row["id"], row["league_id"], row["season_id"]
        ) or len(matches) != 2 or dict(matches) != {"home": row["home_team_id"], "away": row["away_team_id"]} or (
            data.get("placeholder") is not False or data.get("state_id") != 1
            or new_at is None or new_at.date() < date.fromisoformat(proof["requested_end"])
        ):
            raise ValueError(f"unverified fixture source omission: {row['id']}")
        confirmed.append({"fixture_id": row["id"], "league_id": row["league_id"], "season_id": row["season_id"],
                          "home_team_id": row["home_team_id"], "away_team_id": row["away_team_id"],
                          "old_kickoff": old_at.isoformat(), "new_kickoff": new_at.isoformat(),
                          "provider_observed_at": clock().isoformat()})
    return confirmed


def apply_window_exits(cur, confirmed):
    for receipt in confirmed:
        cur.execute("""
            update public.fixtures
            set starting_at = %(new_kickoff)s, provider_observed_at = %(provider_observed_at)s, updated_at = now()
            where id = %(fixture_id)s and league_id = %(league_id)s and season_id = %(season_id)s
              and home_team_id = %(home_team_id)s and away_team_id = %(away_team_id)s
              and starting_at = %(old_kickoff)s and status = 'NS' and status_code = 'NS'
              and home_score is null and away_score is null and home_ht_score is null and away_ht_score is null
              and provider_placeholder is not true and provider_participant_placeholder is not true
              and (provider_observed_at is null or provider_observed_at <= %(provider_observed_at)s)
        """, receipt)
        if cur.rowcount != 1:
            raise ValueError(f"fixture changed during source window exit verification: {receipt['fixture_id']}")


def build_generation(cur, proof: dict[str, Any], exported: list[dict[str, Any]], source_kind: str,
                     *, now: datetime | None = None, runtime_release: str = "") -> dict[str, Any]:
    validate_retrieval(proof)
    if source_kind not in SOURCE_JOB_IDS:
        raise ValueError("unknown fixture source kind")
    provider_ids = set(proof["fixture_ids"])
    expected, _ = core_snapshot(exported)
    if {row["id"] for row in expected} != provider_ids:
        raise ValueError("export did not include every observed provider fixture exactly once")
    # The existing quarantine-safe exporter intentionally withholds full-time
    # scores for postponed/recovering matches. Check the same declared policy.
    cur.execute("""select fixture_id from public.fixture_stats_quality_exclusions
                   where fixture_id = any(%s) and exclusion_type = 'provider_unavailable'
                     and upper(coalesce(evidence->>'provider_status','')) in ('POST','POSTP','POSTPONED')""",
                (sorted(provider_ids),))
    recovering = {row[0] for row in cur.fetchall()}
    for row in expected:
        if row["id"] in recovering or {str(row.get(key) or "").upper() for key in ("status", "status_code")} & {"POST", "POSTP", "POSTPONED"}:
            row["home_score"] = row["away_score"] = None
    rows = read_source(cur, proof["requested_start"], proof["requested_end"], proof["leagues"])
    actual, digest = core_snapshot(rows)
    observed = {row["id"]: row for row in actual}
    mismatched = [row["id"] for row in expected if observed.get(row["id"]) != row]
    if mismatched:
        raise ValueError(f"export read-back differs from observed provider source: {mismatched[:20]}")
    extras = [row for row in actual if row["id"] not in provider_ids]
    unexplained = [row["id"] for row in unexplained_source_rows(actual, provider_ids)]
    if unexplained:
        raise ValueError(f"persisted source has fixtures absent from complete provider response: {unexplained[:20]}")
    completed = (now or datetime.now(UTC)).astimezone(UTC)
    if (completed < instant(proof["completed_at"])
            or completed - instant(proof["started_at"]) > timedelta(hours=1)):
        raise ValueError("source export has stale or reversed provider retrieval evidence")
    return {
        "version": VERSION, "generation_id": str(uuid4()), "source_kind": source_kind,
        "started_at": proof["started_at"], "completed_at": completed.isoformat(),
        "requested_start": proof["requested_start"], "requested_end": proof["requested_end"],
        "time_basis": "UTC", "leagues": sorted(proof["leagues"]), "source_rows": len(actual),
        "content_sha256": digest, "identity_sha256": identity_digest(actual),
        "scopes": dense_scopes(actual, proof["requested_start"], proof["requested_end"], proof["leagues"]),
        "source_contract_version": VERSION, "runtime_release": runtime_release,
        "provider": {"complete": True, "fixture_rows": len(provider_ids),
                     "collection_count": len(proof["collections"]),
                     "page_count": sum(item["page_count"] for item in proof["collections"])},
        "export": {"complete": True, "rows": len(expected), "readback_rows": len(expected)},
        "retained_suppressed_fixture_ids": [row["id"] for row in extras],
    }


def record_generation(cur, generation: dict[str, Any]) -> None:
    duration_ms = int((instant(generation["completed_at"]) - instant(generation["started_at"])).total_seconds() * 1000)
    cur.execute("""insert into operations.pipeline_job_runs
        (job_id,job_name,status,started_at,finished_at,duration_ms,release_id,evidence_summary,evidence)
        values (%s,%s,'success',%s,%s,%s,%s,%s,%s)""", (
        SOURCE_JOB_IDS[generation["source_kind"]], "Complete fixture source generation",
        generation["started_at"], generation["completed_at"], duration_ms,
        generation["runtime_release"][:64] or None,
        f"Complete {generation['source_kind']} source; generation={generation['generation_id']}; rows={generation['source_rows']}",
        Json({"version": VERSION, "fixture_source_generation": generation}),
    ))


def generation_candidates(cur, current: datetime, max_age_minutes: int) -> list:
    cur.execute("""select job_id, finished_at, evidence->'fixture_source_generation'
                   from operations.pipeline_job_runs
                   where job_id = any(%s) and status='success'
                     and finished_at >= %s and finished_at <= %s
                     and evidence->'fixture_source_generation'->>'version' = '1'
                   order by finished_at desc, created_at desc, id desc limit 8""",
                (list(SOURCE_JOB_IDS.values()), current - timedelta(minutes=max_age_minutes),
                 current + timedelta(minutes=5)))
    return cur.fetchall()


def generation_header(job_id, finished, candidate, current, max_age_minutes):
    if (not isinstance(candidate, dict) or candidate.get("version") != VERSION
            or candidate.get("source_contract_version") != VERSION
            or candidate.get("time_basis") != "UTC"
            or candidate.get("provider", {}).get("complete") is not True
            or candidate.get("export", {}).get("complete") is not True
            or SOURCE_JOB_IDS.get(candidate.get("source_kind")) != job_id
            or not isinstance(candidate.get("identity_sha256"), str)
            or len(candidate["identity_sha256"]) != 64):
        raise ValueError("incompatible source generation")
    scope = bounds(candidate["requested_start"], candidate["requested_end"], candidate["leagues"])
    observed = instant(candidate["completed_at"])
    if abs((observed - instant(finished)).total_seconds()) > 1 or not -300 <= (current - observed).total_seconds() <= max_age_minutes * 60:
        raise ValueError("source generation completion timestamp disagrees or is stale")
    return scope, observed


def latest_revision(cur, candidate: dict[str, Any]) -> dict[str, Any] | None:
    # UUID audit IDs have no chronological meaning. The sequence is allocated
    # under the common writer fence, including when wall-clock times coincide.
    # Never search backwards for an old matching revision after a mismatch.
    cur.execute("""select evidence->'fixture_source_revision', finished_at
                   from operations.pipeline_job_runs
                   where job_id=%s and status='success'
                     and evidence ? 'fixture_source_revision'
                     and evidence->'fixture_source_revision'->>'generation_id'=%s
                   order by (evidence->'fixture_source_revision'->>'sequence')::bigint desc,
                            finished_at desc, created_at desc, id desc limit 1""",
                (REVISION_JOB_ID, candidate["generation_id"]))
    rows = cur.fetchall()
    if not rows:
        return None
    revision, finished = rows[0]
    if (not isinstance(revision, dict) or revision.get("version") != VERSION
            or revision.get("generation_id") != candidate["generation_id"]
            or revision.get("source_completed_at") != candidate["completed_at"]
            or revision.get("source_content_sha256") != candidate["content_sha256"]
            or revision.get("identity_sha256") != candidate["identity_sha256"]
            or revision.get("writer") not in REVISION_WRITERS
            or type(revision.get("sequence")) is not int or revision["sequence"] < 1
            or bool(revision.get("parent_revision_id")) != (revision["sequence"] > 1)
            or not isinstance(revision.get("changed_rows"), list)
            or not 0 < len(revision["changed_rows"]) <= MAX_ROWS
            or not isinstance(revision.get("revision_id"), str)
            or abs((instant(revision["recorded_at"]) - instant(finished)).total_seconds()) > 1
            or instant(revision["recorded_at"]) < instant(candidate["completed_at"])):
        raise ValueError("source revision lineage is invalid")
    if not revision.get("parent_revision_id") and revision.get("parent_content_sha256") != candidate["content_sha256"]:
        raise ValueError("first source revision does not descend from its complete generation")
    return revision


def verified_snapshot(cur, candidate, rows):
    normalized, digest = core_snapshot(rows)
    revision = latest_revision(cur, candidate)
    expected_digest = revision["content_sha256"] if revision else candidate["content_sha256"]
    if (digest != expected_digest or identity_digest(normalized) != candidate["identity_sha256"]
            or len(rows) != candidate.get("source_rows")
            or dense_scopes(rows, candidate["requested_start"], candidate["requested_end"], candidate["leagues"]) != candidate.get("scopes")):
        raise ValueError(SOURCE_HASH_DRIFT)
    return normalized, digest, revision


def begin_core_revision(cur, *, now: datetime | None = None) -> list[dict[str, Any]]:
    """Capture eligible predecessors once per transaction, never per batch row.

    Unknown/identity drift is allowed to remain raw source, but receives no
    successor certificate. Only a new complete retrieval can certify it.
    """
    cur.execute("set local statement_timeout = '20s'")
    lock_source_writes(cur)
    current = instant(now or datetime.now(UTC))
    max_age = int(os.environ.get("FIXTURE_DELIVERY_SOURCE_MAX_AGE_MINUTES", "540"))
    contexts, snapshots, verified_scopes = [], {}, set()
    read_rows = 0
    for job_id, finished, candidate in generation_candidates(cur, current, max_age):
        try:
            generation_header(job_id, finished, candidate, current, max_age)
            scope = (candidate["requested_start"], candidate["requested_end"], tuple(candidate["leagues"]))
            if scope in verified_scopes:
                continue
            if scope not in snapshots:
                snapshots[scope] = read_source(cur, scope[0], scope[1], list(scope[2]))
                read_rows += len(snapshots[scope])
                if read_rows > MAX_ROWS:
                    raise RuntimeError("source revision exceeds the total bounded read budget")
            rows, digest, revision = verified_snapshot(cur, candidate, snapshots[scope])
            contexts.append({"generation": candidate, "before": rows, "before_hash": digest,
                             "parent_revision": revision, "scope": scope})
            verified_scopes.add(scope)
        except (ValueError, KeyError, TypeError):
            continue
    return contexts


def finish_core_revision(cur, contexts: list[dict[str, Any]], expected_writes: list[dict[str, Any]],
                         writer: str, *, now: datetime | None = None) -> None:
    """Prove only explicitly expected status/score deltas and audit atomically."""
    if writer not in REVISION_WRITERS:
        raise ValueError("unknown fixture core revision writer")
    expected = {}
    for row in expected_writes:
        if row["id"] in expected:
            raise ValueError("source revision has duplicate expected fixture writes")
        expected[row["id"]] = row
    after_snapshots = {}
    for context in contexts:
        candidate, scope = context["generation"], context["scope"]
        if scope not in after_snapshots:
            after_snapshots[scope] = read_source(cur, scope[0], scope[1], list(scope[2]))
        after, digest = core_snapshot(after_snapshots[scope])
        if digest == context["before_hash"]:
            continue
        # New/removed fixtures, kickoff, league/season or participant changes
        # invalidate completeness. Preserve the legitimate raw mutation only.
        if identity_digest(after) != candidate["identity_sha256"]:
            continue
        before = {row["id"]: row for row in context["before"]}
        changed = [row for row in after if row != before[row["id"]]]
        status_changes = []
        displayed_score_changed = False
        for row in changed:
            write = expected.get(row["id"])
            if write is None:
                raise ValueError("source revision contains an unaccounted core mutation")
            wanted, _ = core_snapshot([{**before[row["id"]], **write}])
            if row != wanted[0]:
                raise ValueError("source revision differs from the explicitly expected core write")
            old = before[row["id"]]
            displayed_score_changed |= any(old[field] != row[field] for field in ("home_score", "away_score"))
            fields = ("status", "status_code")
            if any(old[field] != row[field] for field in fields):
                status_changes.append({
                    "id": row["id"],
                    "before": {field: old[field] for field in fields},
                    "after": {field: row[field] for field in fields},
                })
        recorded = instant(now or datetime.now(UTC))
        revision = {
            "version": VERSION, "revision_id": str(uuid4()),
            "generation_id": candidate["generation_id"],
            "source_completed_at": candidate["completed_at"],
            "source_content_sha256": candidate["content_sha256"],
            "parent_revision_id": (context["parent_revision"] or {}).get("revision_id"),
            "sequence": (context["parent_revision"] or {}).get("sequence", 0) + 1,
            "parent_content_sha256": context["before_hash"], "content_sha256": digest,
            "identity_sha256": candidate["identity_sha256"], "writer": writer,
            "recorded_at": recorded.isoformat(), "changed_rows": changed,
            "status_changes": status_changes,
            "displayed_score_changed": displayed_score_changed,
        }
        cur.execute("""insert into operations.pipeline_job_runs
            (job_id,job_name,status,started_at,finished_at,duration_ms,evidence_summary,evidence)
            values (%s,'Verified fixture core status/score revision','success',%s,%s,0,%s,%s)""",
            (REVISION_JOB_ID, recorded, recorded,
             f"Core revision; generation={candidate['generation_id']}; rows={len(changed)}; writer={writer}",
             Json({"version": VERSION, "fixture_source_revision": revision})))


def select_generation(cur, requested_start: datetime, requested_end: datetime, leagues: list[int],
                      max_age_minutes: int, *, now: datetime | None = None) -> dict[str, Any]:
    current = instant(now or datetime.now(UTC))
    if max_age_minutes <= 0:
        raise ValueError("source maximum age must be positive")
    candidates = generation_candidates(cur, current, max_age_minutes)
    failures = []
    for job_id, finished, candidate in candidates:
        try:
            (first, last, allowed), observed = generation_header(job_id, finished, candidate, current, max_age_minutes)
            if (datetime.combine(first, time.min, UTC) > instant(requested_start)
                    or datetime.combine(last, time.min, UTC) < instant(requested_end)
                    or not set(leagues).issubset(allowed)):
                raise ValueError("source generation does not cover the requested publication")
            rows = read_source(cur, candidate["requested_start"], candidate["requested_end"], allowed)
            _, digest, revision = verified_snapshot(cur, candidate, rows)
            return {
                "kind": "fixture_source_generation", "job_id": job_id,
                "verified_at": observed.isoformat(), "age_seconds": max(0, int((current - observed).total_seconds())),
                "max_age_minutes": max_age_minutes,
                "current_content_sha256": digest,
                "source_revision": {key: revision[key] for key in ("revision_id", "recorded_at", "content_sha256", "sequence")} if revision else None,
                **{key: candidate[key] for key in ("generation_id", "content_sha256", "identity_sha256", "requested_start", "requested_end", "time_basis", "leagues")},
            }
        except (ValueError, KeyError, TypeError) as error:
            failures.append(str(error))
    raise RuntimeError(SOURCE_UNVERIFIED_PREFIX + ("; ".join(dict.fromkeys(failures)) or "no compatible complete source generation"))


def main() -> int:
    parser = argparse.ArgumentParser(description="Inspect verified source coverage without writes")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--leagues", required=True)
    parser.add_argument("--max-age-minutes", type=int, default=540)
    args = parser.parse_args()
    from zoneinfo import ZoneInfo
    source_url = os.environ.get("SUPABASE_DB_URL_SESSION") or os.environ.get("SUPABASE_DB_URL")
    if not source_url:
        raise SystemExit("source database URL is missing")
    with psycopg2.connect(source_url, connect_timeout=20) as conn:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor() as cur:
            cur.execute("set local statement_timeout = '20s'")
            try:
                evidence = select_generation(cur,
                    datetime.combine(date.fromisoformat(args.start_date), time.min, ZoneInfo("Europe/London")),
                    datetime.combine(date.fromisoformat(args.end_date), time.min, ZoneInfo("Europe/London")),
                    [int(value) for value in args.leagues.split(",")], args.max_age_minutes)
            except (RuntimeError, ValueError) as error:
                print(str(error), file=sys.stderr)
                return 2
    print(json.dumps(evidence, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
