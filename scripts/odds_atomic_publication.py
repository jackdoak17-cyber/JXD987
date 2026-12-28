#!/usr/bin/env python3
"""One transaction for canonical odds, readable release odds and observations.

The caller holds the installed global writer flock through CSV preparation.
P3 releases that flock only after this context has acquired the odds DB lock
and prepared the existing pending evidence. The database transaction remains
open until all publication checks pass.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg2

try:
    from .p3_identity_isolation import certify as certify_p3_isolation, other_day_unannounced, schedule_holds
except ImportError:
    from p3_identity_isolation import certify as certify_p3_isolation, other_day_unannounced, schedule_holds

try:
    from .odds_delivery_quote_verification import (
        CUSTOMER_MARKETS, archive_claimed, claim_pending, prepare_claimed,
        record_claimed, restore_claimed,
    )
    from .reconcile_fixture_delivery_odds import reconcile
except ImportError:  # Direct script execution in the installed VPS runtime.
    from odds_delivery_quote_verification import (
        CUSTOMER_MARKETS, archive_claimed, claim_pending, prepare_claimed,
        record_claimed, restore_claimed,
    )
    from reconcile_fixture_delivery_odds import reconcile


def moneyline_module():
    try:
        from . import validate_moneyline_coverage
    except ImportError:  # Direct script execution in the installed VPS runtime.
        import validate_moneyline_coverage
    return validate_moneyline_coverage


class PublicationPhaseTrace:
    """Record bounded phase evidence without SQL text, parameters or credentials."""

    def __init__(self) -> None:
        self.timings: list[dict[str, Any]] = []
        self.failed_phase: str | None = None

    @contextmanager
    def step(self, name: str):
        started = time.monotonic()
        status = "ok"
        try:
            yield
        except BaseException:
            status = "failed"
            self.failed_phase = name
            raise
        finally:
            elapsed_ms = round((time.monotonic() - started) * 1000, 1)
            self.timings.append({"phase": name, "status": status, "elapsed_ms": elapsed_ms})
            try:
                print(f"Odds publication phase {name}: {status} in {elapsed_ms}ms", flush=True)
            except OSError:
                # A closed log pipe must not mask a database error or turn a
                # committed transaction into an apparent publication failure.
                pass


def atomic_pool_mode(db_url: str) -> str:
    """Validate an explicit transaction-pool choice without rewriting the DSN."""
    mode = os.environ.get("ODDS_ATOMIC_POOL_MODE", "session")
    if mode not in {"session", "transaction"}:
        raise ValueError("ODDS_ATOMIC_POOL_MODE must be session or transaction")
    if mode == "transaction":
        try:
            parsed = psycopg2.extensions.parse_dsn(db_url)
        except psycopg2.Error:
            raise ValueError("atomic transaction pool requires a valid existing database DSN") from None
        host = parsed.get("host", "")
        if not re.fullmatch(r"[A-Za-z0-9-]+\.pooler\.supabase\.com", host):
            raise ValueError("atomic transaction pool requires the existing Supavisor pooler host")
        if parsed.get("port") not in {"5432", "6543"}:
            raise ValueError("atomic transaction pool requires an explicit 5432 or 6543 source port")
    return mode


class AtomicOddsPublication:
    def __init__(
        self, mode: str, db_url: str, sqlite_db: Path, league_ids: list[int],
        spool_dir: Path,
    ) -> None:
        if mode not in {"p3", "delivery"}:
            raise ValueError(f"unknown atomic odds mode: {mode}")
        self.mode = mode
        self.sqlite_db = sqlite_db
        self.league_ids = league_ids
        self.spool_dir = spool_dir
        self.pool_mode = atomic_pool_mode(db_url)
        connect_options = {"connect_timeout": 10}
        if self.pool_mode == "transaction":
            connect_options["port"] = 6543
        for attempt in range(2):
            try:
                self.connection = psycopg2.connect(db_url, **connect_options)
                break
            except psycopg2.OperationalError as exc:
                # Supavisor can finish a cold-pool handshake before receiving
                # the backend parameter status. No connection or publication
                # SQL exists yet; retry this precise startup failure once.
                if (
                    self.pool_mode != "transaction"
                    or attempt != 0
                    or str(exc) != "server didn't return client encoding"
                ):
                    raise
                time.sleep(0.15)
        self.claims: list[tuple[Path, Path]] = []
        self.prepared: list[tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]] = []
        self.committed = False
        self.moneyline_report: dict[str, Any] | None = None
        self.release_report: dict[str, Any] | None = None
        self.quote_report: dict[str, int] | None = None
        self.identity_report: dict[str, Any] | None = None
        self.identity_conflicts: list[dict[str, Any]] = []
        self.schedule_holds: list[dict[str, Any]] = []
        self.identity_source_report: dict[str, Any] | None = None
        self.identity_source_scope: dict[str, Any] | None = None
        self.identity_active_before: dict[int, dict[str, Any]] = {}
        self.identity_retry: dict[str, Any] | None = None
        self.identity_retry_sha256: str | None = None
        self.phase_trace = PublicationPhaseTrace()

    def phase_step(self, name: str):
        return self.phase_trace.step(name)

    def prepare(self) -> None:
        """Acquire odds after writer admission, then freeze current evidence."""
        self.verify_writer_fd()
        with self.connection.cursor() as cur:
            for name, env_name, default in (
                ("statement_timeout", "ODDS_STATEMENT_TIMEOUT", "180000"),
                ("lock_timeout", "ODDS_LOCK_TIMEOUT", "15000"),
                ("idle_in_transaction_session_timeout", "ODDS_IDLE_TX_TIMEOUT", "180000"),
            ):
                value = os.environ.get(env_name, default)
                cur.execute("select set_config(%s, %s, true)", (name, value + "ms"))
            cur.execute("select pg_advisory_xact_lock(%s)", (int(os.environ.get("ODDS_ADVISORY_LOCK_KEY", "982374")),))
        self.claims = claim_pending(self.spool_dir)
        self.prepared = prepare_claimed(self.claims, self.sqlite_db, self.league_ids)
        if self.mode == "p3":
            self.release_p3_writer_lock()

    @staticmethod
    def verify_writer_fd() -> None:
        lock_path = os.path.realpath(os.environ.get("ODDS_SYNC_LOCK_FILE", "/var/lock/odds-sync.lock"))
        try:
            held = os.fstat(9)
            expected = os.stat(lock_path)
        except OSError as exc:
            raise RuntimeError("P3 atomic publisher lacks inherited writer-lock fd 9") from exc
        if (held.st_dev, held.st_ino) != (expected.st_dev, expected.st_ino):
            raise RuntimeError("atomic publisher lacks inherited writer-lock fd 9")

    @staticmethod
    def release_p3_writer_lock() -> None:
        AtomicOddsPublication.verify_writer_fd()
        fcntl.flock(9, fcntl.LOCK_UN)

    def capture_pre_usable(self) -> None:
        """Remember exact customer quotes usable under the current kickoff tier."""
        markets = sorted(CUSTOMER_MARKETS)
        with self.connection.cursor() as cur:
            cur.execute(
                """
                create temp table odds_pre_usable on commit drop as
                -- Keep the full quote guard; allow the exact verification join
                -- to filter future quotes before they fill a worktable.
                with future_raw as not materialized (
                  select o.fixture_id, o.bookmaker_id, o.market_key, o.selection_key,
                         coalesce(o.line, -9999::numeric) as line_key,
                         o.price_decimal, o.last_updated_at, f.starting_at,
                         coalesce(o.participant_type, 'team') as participant_type,
                         coalesce(o.participant_id, 0) as participant_id
                  from public.odds_outcomes o
                  join public.fixtures f on f.id = o.fixture_id
                  where f.starting_at > (statement_timestamp() at time zone 'utc')
                    and o.market_key = any(%s)
                    and o.price_decimal > 1 and o.price_decimal <= 500
                ),
                recent_verifications as not materialized (
                  select v.fixture_id, v.bookmaker_id, v.market_key, v.selection_key,
                         v.participant_type, v.participant_id, v.line_key, v.price_decimal,
                         v.source_last_updated_at, v.last_verified_at
                  from public.odds_quote_verifications v
                  where v.market_key = any(%s)
                    and v.last_verified_at >= statement_timestamp() - interval '8 hours'
                    and v.last_verified_at <= statement_timestamp() + interval '2 minutes'
                )
                select o.fixture_id, o.bookmaker_id, o.market_key, o.selection_key,
                       o.line_key, o.price_decimal, o.last_updated_at, o.starting_at,
                       o.participant_type, o.participant_id
                from future_raw o
                join recent_verifications v
                  on v.fixture_id = o.fixture_id
                 and v.bookmaker_id = o.bookmaker_id
                 and v.market_key = o.market_key
                 and v.selection_key = o.selection_key
                 and v.participant_type = o.participant_type
                 and v.participant_id = o.participant_id
                 and v.line_key = o.line_key
                 and v.price_decimal = o.price_decimal
                 and v.source_last_updated_at is not distinct from o.last_updated_at
                where v.last_verified_at <= statement_timestamp() + interval '2 minutes'
                  and v.last_verified_at >= statement_timestamp() -
                    case
                      when o.starting_at <= (statement_timestamp() at time zone 'utc') + interval '2 hours'
                        then interval '2 hours'
                      when o.starting_at <= (statement_timestamp() at time zone 'utc') + interval '1 day'
                        then interval '3 hours'
                      else interval '8 hours'
                    end
                """,
                (markets, markets),
            )

    def _assert_prior_usable_remains_exact(self) -> None:
        # A deliberately removed/rebound participant key is an absence, not a
        # surviving price. For a surviving player/team identity, require fresh
        # exact evidence before changing the price or source timestamp.
        with self.connection.cursor() as cur:
            cur.execute(
                """
                select count(*)::bigint
                  from odds_pre_usable p
                  join public.odds_outcomes o
                    on o.fixture_id = p.fixture_id
                   and o.bookmaker_id = p.bookmaker_id
                   and o.market_key = p.market_key
                   and o.selection_key = p.selection_key
                   and coalesce(o.line, -9999::numeric) = p.line_key
                   and coalesce(o.participant_type, 'team') = p.participant_type
                   and coalesce(o.participant_id, 0) = p.participant_id
                  left join public.odds_quote_verifications v
                    on v.fixture_id = o.fixture_id
                   and v.bookmaker_id = o.bookmaker_id
                   and v.market_key = o.market_key
                   and v.selection_key = o.selection_key
                   and v.participant_type = coalesce(o.participant_type, 'team')
                   and v.participant_id = coalesce(o.participant_id, 0)
                   and v.line_key = coalesce(o.line, -9999::numeric)
                 where (o.price_decimal, o.last_updated_at,
                        coalesce(o.participant_type, 'team'), coalesce(o.participant_id, 0))
                       is distinct from
                       (p.price_decimal, p.last_updated_at, p.participant_type, p.participant_id)
                   and (
                     v.fixture_id is null
                     or v.price_decimal is distinct from o.price_decimal
                     or v.source_last_updated_at is distinct from o.last_updated_at
                     or v.last_verified_at > statement_timestamp() + interval '2 minutes'
                     or v.last_verified_at < statement_timestamp() -
                       case
                         when p.starting_at <= (statement_timestamp() at time zone 'utc') + interval '2 hours'
                           then interval '2 hours'
                         when p.starting_at <= (statement_timestamp() at time zone 'utc') + interval '1 day'
                           then interval '3 hours'
                         else interval '8 hours'
                       end
                   )
                """
            )
            if int(cur.fetchone()[0]):
                raise RuntimeError("publication would replace a usable quote without fresh exact evidence")

    def _validate_p3_moneyline(self) -> None:
        moneyline = moneyline_module()
        excluded = moneyline.load_excluded_league_ids()
        leagues = [league for league in self.league_ids if league not in excluded]
        days_forward = int(os.environ.get("MONEYLINE_COVERAGE_DAYS_FORWARD", "7"))
        fail_below_pct = float(os.environ.get("MONEYLINE_COVERAGE_MIN_PCT", "100"))
        min_price = float(os.environ.get("ODDS_MIN_PRICE", "1.0"))
        max_price = float(os.environ.get("ODDS_MAX_PRICE", "500"))
        reports = [os.environ.get("ODDS_SYNC_REPORT_PATH", "")]
        reports += [path for path in ("/tmp/odds_sync_report_p2.json", "/tmp/odds_sync_report_p1.json") if Path(path).exists()]
        reports = [path for path in reports if path]
        max_evidence_age_hours = float(os.environ.get("MONEYLINE_PROVIDER_REPORT_MAX_AGE_HOURS", "6"))
        placeholder_candidates = moneyline.p3_placeholder_candidates(
            os.environ.get("ODDS_SYNC_REPORT_PATH", ""), datetime.now(timezone.utc), max_evidence_age_hours
        )
        from scripts.export_odds_to_supabase_psql import prematch_holds
        with closing(sqlite3.connect(f"file:{self.sqlite_db}?mode=ro", uri=True)) as source:
            near_holds = prematch_holds(source)
        coverage = moneyline.fetch_league_coverage(
            self.connection, leagues, days_forward, min_price, max_price, placeholder_candidates,
            identity_conflicts=list({row["fixture_id"]: row for row in
                                     [*self.identity_active_before.values(), *self.identity_conflicts,
                                      *near_holds, *self.schedule_holds]}.values()),
        )
        evidence, errors = moneyline.load_provider_evidence(
            reports, max_evidence_age_hours,
            held_ids={row["fixture_id"] for row in [*near_holds, *self.schedule_holds]},
        )
        failures, gaps, pipeline_failures, unresolved = moneyline.evaluate_provider_aware_failures(
            coverage, evidence, fail_below_pct
        )
        self.moneyline_report = {
            "generated_at": moneyline.utc_now_iso(),
            "days_forward": days_forward,
            "fail_below_pct": fail_below_pct,
            "league_ids": leagues,
            "excluded_league_ids": excluded,
            "leagues": coverage,
            "failures": failures,
            "provider_evidence_enabled": True,
            "provider_report_paths": reports,
            "provider_report_max_age_hours": float(os.environ.get("MONEYLINE_PROVIDER_REPORT_MAX_AGE_HOURS", "6")),
            "placeholder_exclusion_candidates": placeholder_candidates,
            "identity_conflict_exclusion_ids": sorted({*self.identity_active_before, *(row["fixture_id"] for row in self.identity_conflicts)}),
            "schedule_hold_fixture_ids": [row["fixture_id"] for row in self.schedule_holds],
            "near_hold_fixture_ids": [row["fixture_id"] for row in near_holds],
            "provider_evidence_fixture_count": len(evidence),
            "provider_evidence_errors": errors,
            "provider_gaps": gaps,
            "provider_pipeline_failures": pipeline_failures,
            "unresolved": unresolved,
            "ok": moneyline.validation_succeeded(failures, errors),
        }
        if not self.moneyline_report["ok"]:
            raise RuntimeError("moneyline coverage validation failed")

    def _prepare_p3_identity(self) -> None:
        report_path = Path(os.environ["ODDS_SYNC_REPORT_PATH"])
        scope_path = Path(os.environ["ODDS_P3_SOURCE_SCOPE_REPORT"])
        report_bytes = report_path.read_bytes()
        report = json.loads(report_bytes)
        scope = json.loads(scope_path.read_text(encoding="utf-8"))
        conflicts = certify_p3_isolation(report, scope, datetime.now(timezone.utc))
        if report.get("identity_isolation_conflicts") != conflicts:
            raise RuntimeError("P3 identity isolation report differs from certified scope")
        holds = schedule_holds(report, scope)
        if (report.get("schedule_holds") or []) != holds:
            raise RuntimeError("P3 schedule holds differ from certified scope")
        self.identity_source_report = report
        self.identity_source_scope = scope
        self.identity_conflicts = conflicts
        with self.connection.cursor() as cur:
            cur.execute("""select fixture_id, league_id, source_starting_at, provider_event_id,
                                  provider_starting_at, source_observed_at, provider_observed_at,
                                  source_scope_sha256, provider_report_sha256
                           from public.fixture_odds_active_conflicts order by fixture_id""")
            active_rows = cur.fetchall()
        if len(active_rows) > 1:
            raise RuntimeError("P3 active identity conflicts exceed the one-fixture isolation limit")
        self.identity_active_before = {int(row[0]): dict(zip(
            ("fixture_id", "league_id", "source_starting_at", "provider_event_id",
             "provider_starting_at", "source_observed_at", "provider_observed_at",
             "source_scope_sha256", "provider_report_sha256"), row)) for row in active_rows}
        retry_path = os.environ.get("ODDS_P3_ACTIVE_RETRY_REPORT")
        if retry_path:
            retry_bytes = Path(retry_path).read_bytes()
            retry_document = json.loads(retry_bytes)
            retry_time = datetime.fromisoformat(str(retry_document["generated_at"]).replace("Z", "+00:00"))
            if (retry_document.get("version") != 1 or retry_time.tzinfo is None
                    or not timedelta(0) <= datetime.now(timezone.utc) - retry_time <= timedelta(minutes=30)
                    or retry_document.get("active_fixture_ids") != sorted(self.identity_active_before)):
                raise RuntimeError("P3 exact-fixture retry evidence is stale or mismatched")
            self.identity_retry = retry_document.get("retry")
            self.identity_retry_sha256 = hashlib.sha256(retry_bytes).hexdigest()
        elif self.identity_active_before:
            raise RuntimeError("P3 active conflict has no exact-fixture retry evidence")
        self.identity_report = {
            "source_scope_sha256": report["canonical_scope_sha256"],
            "provider_report_sha256": hashlib.sha256(report_bytes).hexdigest(),
            "source_observed_at": scope["observed_at"],
            "provider_observed_at": report["generated_at"],
            "conflict_fixture_ids": [row["fixture_id"] for row in conflicts],
            "resolved_fixture_ids": [],
            "deleted_conflict_odds_rows": 0,
            "retried_fixture_ids": [],
            "schedule_hold_fixture_ids": [row["fixture_id"] for row in holds],
            "deleted_schedule_hold_odds_rows": 0,
        }
        # A fixture with no CSV rows has no exporter deletion scope. Remove its
        # prior live odds explicitly, inside this same publication transaction.
        with self.connection.cursor() as cur:
            for conflict in conflicts:
                source_start = datetime.fromisoformat(conflict["source_starting_at"]).replace(tzinfo=None)
                cur.execute(
                    """select exists (
                         select 1 from public.fixtures f
                         where f.id = %s and f.league_id = %s and f.starting_at = %s
                           and upper(regexp_replace(coalesce(f.status, ''), '[^A-Z0-9]+', '_', 'g')) = 'NS'
                           and upper(regexp_replace(coalesce(f.status_code, ''), '[^A-Z0-9]+', '_', 'g')) = 'NS'
                           and f.home_score is null and f.away_score is null
                           and f.home_ht_score is null and f.away_ht_score is null
                       )""",
                    (conflict["fixture_id"], conflict["league_id"], source_start),
                )
                if not cur.fetchone()[0]:
                    raise RuntimeError("P3 conflicted fixture changed before atomic publication")
                cur.execute(
                    """delete from public.odds_outcomes o
                       using public.fixtures f
                       where o.fixture_id = f.id and f.id = %s and f.league_id = %s
                         and f.starting_at = %s
                         and upper(regexp_replace(coalesce(f.status, ''), '[^A-Z0-9]+', '_', 'g')) = 'NS'
                         and upper(regexp_replace(coalesce(f.status_code, ''), '[^A-Z0-9]+', '_', 'g')) = 'NS'
                         and f.home_score is null and f.away_score is null
                         and f.home_ht_score is null and f.away_ht_score is null""",
                    (conflict["fixture_id"], conflict["league_id"], source_start),
                )
                self.identity_report["deleted_conflict_odds_rows"] += cur.rowcount
            for hold in holds:
                # Clear prior prices even if scheduling changed while fetching.
                # A kickoff announced during this run is no reason to stop it:
                # the next scan prices the fixture again.
                cur.execute(
                    """select f.starting_at from public.fixtures f
                       where f.id = %s and f.league_id = %s
                         and f.status in ('NS', 'SCHEDULED', 'TBA', 'POST', 'POSTP', 'POSTPONED')
                         and f.status_code in ('NS', 'SCHEDULED', 'TBA', 'POST', 'POSTP', 'POSTPONED')
                         and f.home_score is null and f.away_score is null
                         and f.home_ht_score is null and f.away_ht_score is null""",
                    (hold["fixture_id"], hold["league_id"]),
                )
                current = cur.fetchone()
                if current is None:
                    continue
                starting_at = current[0] or datetime.fromisoformat(hold["source_starting_at"])
                if starting_at.tzinfo is None:
                    starting_at = starting_at.replace(tzinfo=timezone.utc)
                cur.execute("delete from public.odds_outcomes where fixture_id = %s", (hold["fixture_id"],))
                self.identity_report["deleted_schedule_hold_odds_rows"] += cur.rowcount
                self.schedule_holds.append({**hold, "source_starting_at": starting_at.isoformat(), "schedule_hold": True})

    @staticmethod
    def _next_p3_tick(now: datetime) -> datetime:
        for hours_ahead in range(0, 25):
            candidate = (now + timedelta(hours=hours_ahead)).replace(minute=24, second=0, microsecond=0)
            if candidate > now and candidate.hour in {1, 5, 9, 13, 17, 21}:
                return candidate
        raise RuntimeError("next P3 tick could not be determined")

    @staticmethod
    def _fresh_rollover_report(fixture_id: int, event_id: int, source_starting_at: object) -> tuple[str, int] | None:
        """Require a current P1/P2 producer observation for a re-priced fixture."""
        now = datetime.now(timezone.utc)
        expected = datetime.fromisoformat(str(source_starting_at).replace("Z", "+00:00"))
        if expected.tzinfo is None:
            expected = expected.replace(tzinfo=timezone.utc)
        for lane in ("p1", "p2"):
            path = Path(os.environ.get(f"ODDS_{lane.upper()}_REPORT_PATH", f"/tmp/odds_sync_report_{lane}.json"))
            try:
                report = json.loads(path.read_text(encoding="utf-8"))
                observed = datetime.fromisoformat(str(report["generated_at"]).replace("Z", "+00:00"))
                if (report.get("priority") != lane or observed.tzinfo is None
                        or not timedelta(0) <= now - observed <= timedelta(hours=6)
                        or report.get("errors") or report.get("coverage_gaps") or report.get("market_parse_gaps")):
                    continue
                rows = [row for row in report.get("moneyline_coverage", []) if row.get("fixture_id") == fixture_id]
                if len(rows) != 1:
                    continue
                row = rows[0]
                event = row.get("event")
                event_at = datetime.fromisoformat(str(event["date"]).replace("Z", "+00:00")) if isinstance(event, dict) else None
                if (row.get("matching_status") == "matched" and row.get("event_id") == event_id
                        and row.get("odds_response_status") == "received" and event_at is not None
                        and event_at.tzinfo is not None and abs(event_at - expected) <= timedelta(hours=3)
                        and not other_day_unannounced(expected, event_at.astimezone(timezone.utc))
                        and str(event.get("status")).strip().lower() == "pending"):
                    supported = row.get("supported_moneyline_bookmakers")
                    if not isinstance(supported, list) or not all(isinstance(value, str) for value in supported):
                        continue
                    return observed.isoformat(), len(supported)
            except (OSError, ValueError, TypeError, KeyError):
                continue
        return None

    def _record_p3_identity(self) -> None:
        assert self.identity_report is not None and self.identity_source_report is not None and self.identity_source_scope is not None
        report = self.identity_source_report
        conflict_ids = {row["fixture_id"] for row in self.identity_conflicts}
        now = datetime.now(timezone.utc)
        next_tick = self._next_p3_tick(now)
        coverage = {row["fixture_id"]: row for row in report["moneyline_coverage"]}
        with self.connection.cursor() as cur:
            for conflict in self.identity_conflicts:
                cur.execute("select count(*) from public.odds_outcomes where fixture_id = %s", (conflict["fixture_id"],))
                if int(cur.fetchone()[0]) != 0:
                    raise RuntimeError("conflicted fixture retained canonical odds")
                cur.execute(
                    """insert into public.fixture_odds_identity_observations
                       (fixture_id, league_id, state, source_starting_at, provider_event_id,
                        provider_starting_at, source_observed_at, provider_observed_at,
                        source_scope_sha256, provider_report_sha256, next_retry_at)
                       values (%s, %s, 'conflict', %s, %s, %s, %s, %s, %s, %s, %s)""",
                    (conflict["fixture_id"], conflict["league_id"], conflict["source_starting_at"],
                     conflict["provider_event_id"], conflict["provider_starting_at"],
                     conflict["source_observed_at"], conflict["provider_observed_at"],
                     self.identity_report["source_scope_sha256"],
                     self.identity_report["provider_report_sha256"], next_tick),
                )
            cur.execute("select count(*) from public.odds_outcomes where fixture_id = any(%s)",
                        ([row["fixture_id"] for row in self.schedule_holds],))
            if int(cur.fetchone()[0]) != 0:
                raise RuntimeError("held fixture retained canonical odds")
            # A previous conflict hides the fixture until its identity is resolved.
            # Resolve it before counting this scan's genuinely uncertain matches.
            for hold in self.schedule_holds:
                if hold.get("unsafe_event") or hold["fixture_id"] not in self.identity_active_before:
                    continue
                cur.execute(
                    """insert into public.fixture_odds_identity_observations
                       (fixture_id, league_id, state, resolution_reason, source_starting_at,
                        provider_event_id, provider_starting_at, source_observed_at, provider_observed_at,
                        source_scope_sha256, provider_report_sha256)
                       values (%s, %s, 'resolved', 'schedule_unconfirmed', %s, %s, %s, %s, %s, %s, %s)""",
                    (hold["fixture_id"], hold["league_id"],
                     self.identity_source_scope["canonical_p3_starting_at"][str(hold["fixture_id"])],
                     hold["provider_event_id"], hold["provider_starting_at"], hold["source_observed_at"],
                     hold["provider_observed_at"], self.identity_report["source_scope_sha256"],
                     self.identity_report["provider_report_sha256"]),
                )
                self.identity_report["resolved_fixture_ids"].append(hold["fixture_id"])
            cur.execute("select fixture_id from public.fixture_odds_active_conflicts")
            active_ids = {int(row[0]) for row in cur.fetchall()}
            if len(active_ids) > 1:
                raise RuntimeError("P3 active identity conflicts exceed the one-fixture isolation limit")
            for fixture_id in sorted(active_ids - conflict_ids):
                row = coverage.get(fixture_id)
                prior = self.identity_active_before.get(fixture_id)
                retry = self.identity_retry if isinstance(self.identity_retry, dict) and self.identity_retry.get("fixture_id") == fixture_id else None
                source_start = self.identity_source_scope["canonical_p3_starting_at"].get(str(fixture_id))
                source_observed = self.identity_report["source_observed_at"]
                provider_observed = self.identity_report["provider_observed_at"]
                scope_hash = self.identity_report["source_scope_sha256"]
                provider_hash = self.identity_report["provider_report_sha256"]
                resolution_reason = "matched_fresh_quote"
                if row is None and prior is not None:
                    cur.execute("""select league_id, starting_at, status, status_code, home_score, away_score
                                   from public.fixtures where id = %s""", (fixture_id,))
                    canonical = cur.fetchone()
                    if canonical and int(canonical[0]) == int(prior["league_id"]):
                        current_start = canonical[1].replace(tzinfo=timezone.utc) if canonical[1].tzinfo is None else canonical[1]
                        source_start = current_start.isoformat()
                        source_observed = retry.get("source_observed_at") if retry and retry.get("source_observed_at") else prior["source_observed_at"]
                        provider_observed = retry.get("provider_observed_at") if retry and retry.get("provider_observed_at") else prior["provider_observed_at"]
                        scope_hash = prior["source_scope_sha256"]
                        provider_hash = self.identity_retry_sha256 if retry and self.identity_retry_sha256 else prior["provider_report_sha256"]
                        if retry and retry.get("status") == "official_final" and \
                                str(canonical[2]).upper() in {"FT", "AET", "PEN", "FT_PEN"} and \
                                str(canonical[3]).upper() in {"FT", "AET", "PEN", "FT_PEN"} and \
                                canonical[4] is not None and canonical[5] is not None and current_start <= now:
                            cur.execute("select count(*) from public.odds_outcomes where fixture_id = %s", (fixture_id,))
                            if int(cur.fetchone()[0]) == 0:
                                row = {"league_id": prior["league_id"], "event_id": prior["provider_event_id"],
                                       "event": {"date": prior["provider_starting_at"]},
                                       "matching_status": "official_final", "odds_response_status": "empty"}
                                resolution_reason = "official_final_no_odds"
                        elif retry and retry.get("status") == "matched" and isinstance(retry.get("event"), dict):
                            event = retry["event"]
                            try:
                                event_at = datetime.fromisoformat(str(event["date"]).replace("Z", "+00:00"))
                                valid_event = (event_at.tzinfo is not None and abs(event_at - current_start) <= timedelta(hours=3)
                                               and not other_day_unannounced(current_start, event_at.astimezone(timezone.utc))
                                               and type(event.get("event_id")) is int)
                            except (KeyError, TypeError, ValueError):
                                valid_event = False
                            if valid_event and retry.get("odds_response_status") == "empty":
                                cur.execute("select count(*) from public.odds_outcomes where fixture_id = %s", (fixture_id,))
                                if int(cur.fetchone()[0]) == 0:
                                    row = {"league_id": prior["league_id"], "event_id": event["event_id"],
                                           "event": {"date": event["date"]}, "matching_status": "matched",
                                           "odds_response_status": "empty"}
                                    resolution_reason = "matched_no_price"
                            elif valid_event and retry.get("odds_response_status") == "received":
                                p12_evidence = self._fresh_rollover_report(fixture_id, event["event_id"], current_start)
                                if p12_evidence:
                                    cur.execute("select count(*) from public.odds_outcomes where fixture_id = %s and market_key = any(%s)",
                                                (fixture_id, list(CUSTOMER_MARKETS)))
                                    live_customer_rows = int(cur.fetchone()[0])
                                    if live_customer_rows or p12_evidence[1] == 0:
                                        row = {"league_id": prior["league_id"], "event_id": event["event_id"],
                                               "event": {"date": event["date"]}, "matching_status": "matched",
                                               "odds_response_status": "received"}
                                        provider_observed = p12_evidence[0]
                                        if live_customer_rows == 0:
                                            resolution_reason = "matched_no_price"
                if not row or row.get("matching_status") not in {"matched", "official_final"} or row.get("odds_response_status") not in {"received", "empty"}:
                    if prior is not None:
                        cur.execute("""insert into public.fixture_odds_identity_observations
                            (fixture_id, league_id, state, source_starting_at, provider_event_id,
                             provider_starting_at, source_observed_at, provider_observed_at,
                             source_scope_sha256, provider_report_sha256, next_retry_at)
                            values (%s,%s,'retry',%s,%s,%s,%s,%s,%s,%s,%s)""",
                            (fixture_id, prior["league_id"], source_start if retry and retry.get("status") in {"unmatched", "ambiguous", "matched", "official_final", "source_not_open"} else prior["source_starting_at"], prior["provider_event_id"],
                             prior["provider_starting_at"], source_observed, provider_observed,
                             scope_hash, provider_hash, next_tick))
                        self.identity_report["retried_fixture_ids"].append(fixture_id)
                    continue
                if row["odds_response_status"] == "empty" and resolution_reason == "matched_fresh_quote":
                    resolution_reason = "matched_no_price"
                if row["odds_response_status"] == "empty":
                    cur.execute("select count(*) from public.odds_outcomes where fixture_id = %s", (fixture_id,))
                    if int(cur.fetchone()[0]) != 0:
                        raise RuntimeError("no-price fixture retained stale canonical odds")
                elif fixture_id in coverage:
                    supported = row.get("supported_moneyline_bookmakers")
                    if not isinstance(supported, list):
                        raise RuntimeError("resolved fixture lacks supported-bookmaker evidence")
                    if supported:
                        cur.execute("select count(*) from public.odds_outcomes where fixture_id = %s and market_key = any(%s)",
                                    (fixture_id, list(CUSTOMER_MARKETS)))
                        if int(cur.fetchone()[0]) == 0:
                            raise RuntimeError("resolved fixture dropped supported canonical odds")
                cur.execute(
                    """select count(*) from public.odds_outcomes o
                       where o.fixture_id = %s and o.market_key = any(%s)
                         and not exists (
                           select 1 from public.odds_quote_verifications v
                           where v.fixture_id = o.fixture_id and v.bookmaker_id = o.bookmaker_id
                             and v.market_key = o.market_key and v.selection_key = o.selection_key
                             and v.participant_type = coalesce(o.participant_type, 'team')
                             and v.participant_id = coalesce(o.participant_id, 0)
                             and v.line_key = coalesce(o.line, -9999::numeric)
                             and v.price_decimal = o.price_decimal
                             and v.source_last_updated_at is not distinct from o.last_updated_at
                             and v.last_verified_at between %s::timestamptz - interval '5 minutes'
                                                        and statement_timestamp() + interval '2 minutes'
                         )""",
                    (fixture_id, list(CUSTOMER_MARKETS), provider_observed),
                )
                if int(cur.fetchone()[0]) != 0:
                    raise RuntimeError("resolved fixture has unverified canonical prices")
                event = row["event"]
                cur.execute(
                    """insert into public.fixture_odds_identity_observations
                       (fixture_id, league_id, state, resolution_reason, source_starting_at, provider_event_id,
                        provider_starting_at, source_observed_at, provider_observed_at,
                        source_scope_sha256, provider_report_sha256, next_retry_at)
                       values (%s, %s, 'resolved', %s, %s, %s, %s, %s, %s, %s, %s, null)""",
                    (fixture_id, row["league_id"], resolution_reason, source_start,
                     row["event_id"], event["date"],
                     source_observed, provider_observed, scope_hash, provider_hash),
                )
                self.identity_report["resolved_fixture_ids"].append(fixture_id)

    def before_commit(self) -> None:
        if self.mode == "p3":
            with self.phase_step("identity_isolation_prepare"):
                self._prepare_p3_identity()
            with self.phase_step("moneyline_validation"):
                self._validate_p3_moneyline()
        with self.phase_step("release_reconcile"):
            self.release_report = reconcile(self.connection, commit=False)
        # The reconciler narrows its own statements to 60 s. Restore the
        # exporter's existing bound for the quote RPC and final identity read.
        with self.phase_step("restore_statement_timeout"):
            with self.connection.cursor() as cur:
                cur.execute(
                    "select set_config('statement_timeout', %s, true)",
                    (os.environ.get("ODDS_STATEMENT_TIMEOUT", "180000") + "ms",),
                )
        with self.phase_step("quote_record"):
            self.quote_report = record_claimed(self.connection, self.prepared)
        with self.phase_step("prior_usable_assert"):
            self._assert_prior_usable_remains_exact()
        if self.mode == "p3":
            with self.phase_step("identity_isolation_record"):
                self._record_p3_identity()

    def mark_committed(self) -> None:
        self.committed = True

    def _write_moneyline_report(self) -> None:
        if self.moneyline_report is None:
            return
        self.moneyline_report["publication_committed"] = self.committed
        out_json = Path("/tmp/moneyline_coverage_report_p3.json")
        out_md = Path("/tmp/moneyline_coverage_report_p3.md")
        out_json.write_text(json.dumps(self.moneyline_report, indent=2, default=str), encoding="utf-8")
        out_md.write_text(moneyline_module().build_markdown_report(self.moneyline_report), encoding="utf-8")

    def finalize(self) -> None:
        if not self.committed:
            raise RuntimeError("cannot finalize uncommitted odds publication")
        try:
            archive_claimed(self.claims, self.spool_dir)
        except Exception:
            # The DB commit is durable; replaying a still-claimed file is safe.
            restore_claimed(self.claims)
            raise
        if self.mode == "p3":
            self._write_moneyline_report()
        if self.mode == "delivery" and self.release_report is not None:
            Path("/tmp/fixture_delivery_odds_sync_report.json").write_text(
                json.dumps(self.release_report, indent=2, default=str), encoding="utf-8"
            )

    def close(self) -> None:
        if not self.committed:
            try:
                self.connection.rollback()
            except psycopg2.Error:
                # A disconnected server already discarded the open transaction.
                pass
            finally:
                restore_claimed(self.claims)
            if self.moneyline_report is not None:
                self._write_moneyline_report()
            if self.release_report is not None:
                self.release_report = {
                    "status": "rolled_back",
                    "attempted": self.release_report,
                }
        self.connection.close()
