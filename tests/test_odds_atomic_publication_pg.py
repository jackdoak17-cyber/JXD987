"""Disposable-Postgres rollback test using the installed quote-record RPC.

Set ODDS_ATOMIC_TEST_DATABASE_URL to a local database whose name starts with
odds_atomic_test_. No production database can pass this guard.
"""

from __future__ import annotations

import csv
import json
import os
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
from psycopg2.extensions import parse_dsn

from scripts.export_odds_to_supabase_psql import stage_and_upsert
from scripts.odds_atomic_publication import AtomicOddsPublication
from scripts.reconcile_fixture_delivery_odds import reconcile


ROOT = Path(__file__).resolve().parents[1]
SCHEMA = """
create schema operations;
create extension if not exists pgcrypto;
create table public.fixtures(
  id bigint primary key, league_id int, starting_at timestamp,
  status text, status_code text, home_score int, away_score int,
  home_team_id bigint, away_team_id bigint,
  home_ht_score int, away_ht_score int,
  provider_placeholder boolean default false,
  provider_participant_placeholder boolean default false,
  provider_observed_at timestamptz
);
create table public.odds_outcomes(
  id bigserial primary key, fixture_id bigint, bookmaker_id int,
  market_key text, selection_key text, line numeric, price_decimal numeric,
  price_american int, participant_type text, participant_id bigint,
  last_updated_at timestamptz
);
create unique index odds_outcomes_identity on public.odds_outcomes(
  fixture_id, bookmaker_id, market_key, selection_key, (coalesce(line,-9999))
);
create table public.odds_quote_verifications(
  fixture_id bigint not null, bookmaker_id int not null,
  market_key text not null, selection_key text not null,
  participant_type text not null, participant_id bigint not null,
  line_key numeric not null, price_decimal numeric not null,
  source_last_updated_at timestamptz, last_verified_at timestamptz not null,
  source_run_id text not null,
  primary key(fixture_id,bookmaker_id,market_key,selection_key,
              participant_type,participant_id,line_key)
);
create table public.fixture_delivery_releases(
  id uuid primary key, status text, pin_expires_at timestamptz, odds_rows int,
  metadata jsonb not null default '{}'::jsonb
);
create table public.fixture_delivery_current_publication(
  publication_key text primary key, release_id uuid
);
create table public.fixture_delivery_schedule(
  release_id uuid, fixture_id bigint, league_id int,
  primary key(release_id,fixture_id)
);
create table public.fixture_delivery_odds(
  release_id uuid, fixture_id bigint, bookmaker_id int, market_key text,
  selection_key text, participant_type text, participant_id bigint,
  line numeric, line_key numeric, price_decimal numeric, price_american int,
  source_last_updated_at timestamptz, observed_at timestamptz
);
create table public.fixture_delivery_odds_receipts (
  id bigint generated always as identity primary key, release_id uuid,
  version integer, kind text, row_count bigint, content_sha256 text,
  source_sha256 text, source_ref text, source_watermark timestamptz,
  rows_written integer, write_txid bigint, recorded_at timestamptz default now()
);
create table public.fixture_odds_identity_observations (
  id bigint generated always as identity primary key, fixture_id bigint not null,
  league_id bigint not null, state text not null,
  resolution_reason text, source_starting_at timestamptz not null,
  provider_event_id bigint, provider_starting_at timestamptz,
  source_observed_at timestamptz not null, provider_observed_at timestamptz not null,
  source_scope_sha256 text not null, provider_report_sha256 text not null,
  next_retry_at timestamptz, recorded_at timestamptz default now(),
  constraint fixture_odds_identity_observations_check check (
    (state in ('conflict','retry') and provider_event_id is not null and provider_starting_at is not null
     and next_retry_at is not null and resolution_reason is null)
    or (state='resolved' and next_retry_at is null
        and resolution_reason in ('matched_fresh_quote','matched_no_price','official_final_no_odds')))
);
create function public.reject_fixture_odds_identity_observation_mutation()
returns trigger language plpgsql as $$ begin
  raise exception 'fixture identity observations are append-only';
end; $$;
create trigger fixture_odds_identity_observations_immutable
before update or delete on public.fixture_odds_identity_observations
for each row execute function public.reject_fixture_odds_identity_observation_mutation();
create view public.fixture_odds_active_conflicts as
select fixture_id, league_id, source_starting_at, provider_event_id,
  provider_starting_at, source_observed_at, provider_observed_at,
  source_scope_sha256, provider_report_sha256, next_retry_at
from (select distinct on (fixture_id) * from public.fixture_odds_identity_observations
      order by fixture_id, id desc) latest
where state in ('conflict', 'retry');
create function operations.fixture_odds_fingerprint(p_release_id uuid)
returns table(row_count bigint, content_sha256 text, source_sha256 text)
language sql stable as $$
  select count(*)::bigint,
    encode(digest(coalesce(jsonb_agg(jsonb_build_array(o.fixture_id, o.bookmaker_id,
      o.market_key, o.selection_key, o.participant_type, o.participant_id,
      o.line, o.line_key, o.price_decimal, o.price_american,
      o.source_last_updated_at, o.observed_at) order by o.fixture_id, o.bookmaker_id,
      o.market_key, o.selection_key)::text, '[]'), 'sha256'), 'hex'),
    encode(digest(coalesce(jsonb_agg(jsonb_build_array(o.fixture_id, o.bookmaker_id,
      o.market_key, o.selection_key, o.participant_type, o.participant_id,
      o.line, o.line_key, o.price_decimal, o.price_american,
      o.source_last_updated_at) order by o.fixture_id, o.bookmaker_id,
      o.market_key, o.selection_key)::text, '[]'), 'sha256'), 'hex')
  from public.fixture_delivery_odds o where o.release_id = p_release_id;
$$;
"""
RELEASE = "11111111-1111-1111-1111-111111111111"
SOURCE_OLD = "2026-11-21T21:00:00Z"
SOURCE_NEW = "2026-11-21T22:00:00Z"


@unittest.skipUnless(os.environ.get("ODDS_ATOMIC_TEST_DATABASE_URL"), "disposable Postgres URL not set")
class AtomicOddsPostgresTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.url = os.environ["ODDS_ATOMIC_TEST_DATABASE_URL"]
        database = parse_dsn(cls.url).get("dbname", "")
        if not database.startswith("odds_atomic_test_"):
            raise RuntimeError("atomic integration tests require a disposable odds_atomic_test_ database")
        with psycopg2.connect(cls.url) as conn:
            with conn.cursor() as cur:
                cur.execute("drop schema if exists operations cascade; drop schema public cascade; create schema public;")
                cur.execute(SCHEMA)
                cur.execute((ROOT / "supabase/migrations/20261228003500_p3_schedule_hold_resolution.sql").read_text())
                cur.execute((ROOT / "tests/fixtures/odds_quote_verifications_record.sql").read_text())

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.spool = self.root / "spool"
        (self.spool / "pending").mkdir(parents=True)
        self.sqlite_db = self.root / "source.sqlite"
        with sqlite3.connect(self.sqlite_db) as source:
            source.executescript("""
                create table fixtures(id integer primary key,league_id integer,starting_at text);
                create table odds_outcomes(
                  fixture_id integer,bookmaker_id integer,market_key text,
                  selection_key text,participant_type text,participant_id integer,
                  line numeric,price_decimal numeric,last_updated_at text
                );
            """)
            source.execute(
                "insert into fixtures values(1001,384,?)",
                ((datetime.now(timezone.utc) + timedelta(hours=12)).isoformat(),),
            )
            source.execute(
                "insert into odds_outcomes values(1001,2,'moneyline','home','team',11,null,2.5,?)",
                (SOURCE_NEW,),
            )
        self.csv_path = self.root / "stage.csv"
        with self.csv_path.open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow([
                "fixture_id", "bookmaker_id", "market_key", "selection_key",
                "line", "price_decimal", "price_american", "participant_type",
                "participant_id", "last_updated_at",
            ])
            writer.writerow([1001, 2, "moneyline", "home", "", 2.5, 150, "team", 11, SOURCE_NEW])
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    truncate public.odds_outcomes, public.odds_quote_verifications,
                      public.fixture_delivery_releases,
                      public.fixture_delivery_current_publication,
                      public.fixture_delivery_schedule,
                      public.fixture_delivery_odds,
                      public.fixture_delivery_odds_receipts,
                      public.fixture_odds_identity_observations restart identity;
                """)
                cur.execute(
                    "insert into public.fixtures(id,league_id,starting_at,status,status_code,home_score,away_score,home_team_id,away_team_id) "
                    "values(1001,384,%s,'NS','NS',null,null,11,22) "
                    "on conflict(id) do update set starting_at=excluded.starting_at, status='NS', status_code='NS', home_score=null, away_score=null",
                    (datetime.now(timezone.utc) + timedelta(hours=12),),
                )
                cur.execute(
                    "insert into public.odds_outcomes(fixture_id,bookmaker_id,market_key,"
                    "selection_key,line,price_decimal,price_american,participant_type,"
                    "participant_id,last_updated_at) values(1001,2,'moneyline','home',"
                    "null,2.0,100,'team',11,%s)",
                    (SOURCE_OLD,),
                )
                cur.execute(
                    "insert into public.odds_quote_verifications values "
                    "(1001,2,'moneyline','home','team',11,-9999,2.0,%s,now()-interval '10 minutes','old-run-1001')",
                    (SOURCE_OLD,),
                )
                cur.execute(
                    "insert into public.fixture_delivery_releases values (%s,'published',now()+interval '1 day',1)",
                    (RELEASE,),
                )
                cur.execute(
                    "insert into public.fixture_delivery_current_publication values('fixtures',%s)",
                    (RELEASE,),
                )
                cur.execute(
                    "insert into public.fixture_delivery_schedule values(%s,1001,384)",
                    (RELEASE,),
                )
                cur.execute(
                    "insert into public.fixture_delivery_odds values "
                    "(%s,1001,2,'moneyline','home','team',11,null,-9999,2.0,100,%s,now())",
                    (RELEASE, SOURCE_OLD),
                )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def observation(self, observed_at: datetime | None = None) -> None:
        now = datetime.now(timezone.utc)
        document = {
            "schema_version": 1,
            "source": "odds_api_provider_response",
            "run_id": "new-run-1001",
            "lane": "p2",
            "generated_at": now.isoformat(),
            "quotes": [{
                "fixture_id": 1001,
                "bookmaker_id": 2,
                "market_key": "moneyline",
                "selection_key": "home",
                "participant_type": "team",
                "participant_id": 11,
                "line": None,
                "price_decimal": 2.5,
                "source_last_updated_at": SOURCE_NEW,
                "observed_at": (observed_at or now).isoformat(),
            }],
            "errors": [],
        }
        (self.spool / "pending" / "p2-test.json").write_text(json.dumps(document))

    def publish(self, inject_after_reconcile: bool = False,
                complete_snapshot: bool = False) -> None:
        context = AtomicOddsPublication(
            "delivery", self.url, self.sqlite_db, [384], self.spool,
        )
        try:
            # The installed wrapper owns fd 9; this disposable DB test owns
            # only the database/spool transaction boundary.
            with patch.object(AtomicOddsPublication, "verify_writer_fd"):
                context.prepare()
            if inject_after_reconcile:
                def fail_after_reconcile() -> None:
                    context.release_report = reconcile(context.connection, commit=False)
                    raise RuntimeError("injected after release reconciliation")
                context.before_commit = fail_after_reconcile
            stage_and_upsert(
                self.url, self.csv_path, "test", [384], 0, 14,
                ["moneyline"], False, None, None, True, atomic_context=context,
                complete_snapshot=complete_snapshot,
                publication_bookmaker_ids=[2] if complete_snapshot else None,
            )
            context.mark_committed()
            context.finalize()
        finally:
            context.close()

    def publish_p3_identity(self, conflicts: list[dict], retry: dict | None = None,
                            *, inject_after_identity: bool = False,
                            p2_report: dict | None = None) -> None:
        now = datetime.now(timezone.utc)
        report_path = self.root / "p3-report.json"
        scope_path = self.root / "p3-scope.json"
        retry_path = self.root / "p3-active-retry.json"
        p2_path = self.root / "p2-report.json"
        report_path.write_text(json.dumps({"priority": "p3", "generated_at": now.isoformat(),
            "canonical_scope_sha256": "a" * 64, "identity_isolation_conflicts": conflicts,
            "moneyline_coverage": [{"fixture_id": row["fixture_id"], "matching_status": "identity_conflict"} for row in conflicts]}))
        scope_path.write_text(json.dumps({"observed_at": now.isoformat(), "canonical_p3_starting_at": {}}))
        retry_path.write_text(json.dumps({"version": 1, "generated_at": now.isoformat(),
            "active_fixture_ids": [] if conflicts else [1001], "retry": retry}))
        if p2_report is not None:
            p2_path.write_text(json.dumps(p2_report))
        context = AtomicOddsPublication("p3", self.url, self.sqlite_db, [384], self.spool)
        try:
            with patch.object(AtomicOddsPublication, "verify_writer_fd"), patch.object(
                AtomicOddsPublication, "release_p3_writer_lock"
            ):
                context.prepare()
            original_record = context._record_p3_identity
            if inject_after_identity:
                def fail_after_identity() -> None:
                    original_record()
                    raise RuntimeError("injected after identity observation")
                context._record_p3_identity = fail_after_identity
            with patch.dict(os.environ, {
                "ODDS_SYNC_REPORT_PATH": str(report_path),
                "ODDS_P3_SOURCE_SCOPE_REPORT": str(scope_path),
                "ODDS_P3_ACTIVE_RETRY_REPORT": str(retry_path),
                "ODDS_P2_REPORT_PATH": str(p2_path),
            }), patch("scripts.odds_atomic_publication.certify_p3_isolation", return_value=conflicts), patch.object(
                context, "_validate_p3_moneyline"
            ):
                stage_and_upsert(self.url, self.csv_path, "test", [384], 0, 14,
                    ["moneyline"], False, None, None, True, atomic_context=context)
            context.mark_committed()
            context.finalize()
        finally:
            context.close()

    def test_p3_conflict_deletion_visibility_receipt_and_immutable_evidence(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select starting_at from public.fixtures where id=1001")
                source_start = cur.fetchone()[0].replace(tzinfo=timezone.utc).isoformat()
        conflict = {"fixture_id": 1001, "league_id": 384, "source_starting_at": source_start,
            "provider_event_id": 8001, "provider_starting_at": (datetime.fromisoformat(source_start) - timedelta(days=1)).isoformat(),
            "source_observed_at": datetime.now(timezone.utc).isoformat(),
            "provider_observed_at": datetime.now(timezone.utc).isoformat()}
        self.publish_p3_identity([conflict])
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select count(*) from public.fixtures where id=1001")
                self.assertEqual(cur.fetchone()[0], 1)
                cur.execute("select count(*) from public.odds_outcomes where fixture_id=1001")
                self.assertEqual(cur.fetchone()[0], 0)
                cur.execute("select count(*) from public.fixture_delivery_odds where fixture_id=1001")
                self.assertEqual(cur.fetchone()[0], 0)
                cur.execute("select state, next_retry_at is not null from public.fixture_odds_identity_observations")
                self.assertEqual(cur.fetchone(), ("conflict", True))
                cur.execute("select row_count from public.fixture_delivery_odds_receipts order by id desc limit 1")
                self.assertEqual(cur.fetchone()[0], 0)
                with self.assertRaisesRegex(psycopg2.Error, "append-only"):
                    cur.execute("update public.fixture_odds_identity_observations set state='resolved' where fixture_id=1001")

    def test_p3_conflict_observation_rolls_back_with_odds_and_receipt(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select starting_at from public.fixtures where id=1001")
                source_start = cur.fetchone()[0].replace(tzinfo=timezone.utc).isoformat()
        conflict = {"fixture_id": 1001, "league_id": 384, "source_starting_at": source_start,
            "provider_event_id": 8001, "provider_starting_at": (datetime.fromisoformat(source_start) - timedelta(days=1)).isoformat(),
            "source_observed_at": datetime.now(timezone.utc).isoformat(),
            "provider_observed_at": datetime.now(timezone.utc).isoformat()}
        with self.assertRaisesRegex(RuntimeError, "injected after identity observation"):
            self.publish_p3_identity([conflict], inject_after_identity=True)
        self.assertEqual(self.identities(), ("2.0", "2.0", "2.0"))
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select count(*) from public.fixture_odds_identity_observations")
                self.assertEqual(cur.fetchone()[0], 0)

    def test_p3_active_conflict_recovers_after_rollover_to_p2_with_fresh_quote(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select starting_at from public.fixtures where id=1001")
                original = cur.fetchone()[0].replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        conflict = {"fixture_id": 1001, "league_id": 384, "source_starting_at": original.isoformat(),
            "provider_event_id": 8001, "provider_starting_at": (original - timedelta(days=1)).isoformat(),
            "source_observed_at": now.isoformat(), "provider_observed_at": now.isoformat()}
        self.publish_p3_identity([conflict])
        corrected = datetime.now(timezone.utc) + timedelta(hours=1)
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("update public.fixtures set starting_at=%s where id=1001", (corrected,))
                cur.execute("""insert into public.odds_outcomes
                    (fixture_id,bookmaker_id,market_key,selection_key,price_decimal,price_american,
                     participant_type,participant_id,last_updated_at)
                    values (1001,2,'moneyline','home',2.5,150,'team',11,%s)""", (SOURCE_NEW,))
                cur.execute("""update public.odds_quote_verifications set price_decimal=2.5,
                    source_last_updated_at=%s,last_verified_at=now(),source_run_id='p2-fresh-1001'
                    where fixture_id=1001""", (SOURCE_NEW,))
        observed = datetime.now(timezone.utc).isoformat()
        event = {"event_id": 9001, "date": corrected.isoformat(), "home": "Home", "away": "Away"}
        retry = {"version": 1, "fixture_id": 1001, "status": "matched", "event": event,
                 "odds_response_status": "received", "source_observed_at": observed,
                 "provider_observed_at": observed}
        p2_report = {"priority": "p2", "generated_at": observed, "errors": [],
            "coverage_gaps": [], "market_parse_gaps": [], "moneyline_coverage": [{
                "fixture_id": 1001, "matching_status": "matched", "event_id": 9001,
                "event": {"date": corrected.isoformat(), "status": "pending"}, "odds_response_status": "received",
                "supported_moneyline_bookmakers": ["bet365"]}]}
        self.publish_p3_identity([], retry, p2_report=p2_report)
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select count(*) from public.fixture_odds_active_conflicts")
                self.assertEqual(cur.fetchone()[0], 0)
                cur.execute("select state,resolution_reason from public.fixture_odds_identity_observations order by id desc limit 1")
                self.assertEqual(cur.fetchone(), ("resolved", "matched_fresh_quote"))
                cur.execute("select price_decimal::text from public.fixture_delivery_odds where fixture_id=1001")
                self.assertEqual(cur.fetchone()[0], "2.5")

    def test_p3_active_conflict_recovers_no_price_after_rollover(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select starting_at from public.fixtures where id=1001")
                original = cur.fetchone()[0].replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        conflict = {"fixture_id": 1001, "league_id": 384, "source_starting_at": original.isoformat(),
            "provider_event_id": 8001, "provider_starting_at": (original - timedelta(days=1)).isoformat(),
            "source_observed_at": now.isoformat(), "provider_observed_at": now.isoformat()}
        self.publish_p3_identity([conflict])
        corrected = datetime.now(timezone.utc) + timedelta(hours=1)
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("update public.fixtures set starting_at=%s where id=1001", (corrected,))
        self.csv_path.write_text("fixture_id,bookmaker_id,market_key,selection_key,line,price_decimal,price_american,participant_type,participant_id,last_updated_at\n")
        observed = datetime.now(timezone.utc).isoformat()
        retry = {"version": 1, "fixture_id": 1001, "status": "matched",
                 "event": {"event_id": 9001, "date": corrected.isoformat()},
                 "odds_response_status": "empty", "source_observed_at": observed,
                 "provider_observed_at": observed}
        self.publish_p3_identity([], retry)
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select state,resolution_reason from public.fixture_odds_identity_observations order by id desc limit 1")
                self.assertEqual(cur.fetchone(), ("resolved", "matched_no_price"))
                cur.execute("select count(*) from public.odds_outcomes where fixture_id=1001")
                self.assertEqual(cur.fetchone()[0], 0)

    def test_p3_conflict_retains_hold_until_official_final_then_restores_history_without_odds(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select starting_at from public.fixtures where id=1001")
                original = cur.fetchone()[0].replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        conflict = {"fixture_id": 1001, "league_id": 384, "source_starting_at": original.isoformat(),
            "provider_event_id": 8001, "provider_starting_at": (original - timedelta(days=1)).isoformat(),
            "source_observed_at": now.isoformat(), "provider_observed_at": now.isoformat()}
        self.publish_p3_identity([conflict])
        observed = datetime.now(timezone.utc).isoformat()
        self.csv_path.write_text("fixture_id,bookmaker_id,market_key,selection_key,line,price_decimal,price_american,participant_type,participant_id,last_updated_at\n")
        self.publish_p3_identity([], {"version": 1, "fixture_id": 1001, "status": "unmatched",
                                      "source_observed_at": observed, "provider_observed_at": observed})
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select state from public.fixture_odds_identity_observations order by id desc limit 1")
                self.assertEqual(cur.fetchone()[0], "retry")
                cur.execute("select count(*) from public.fixture_odds_active_conflicts")
                self.assertEqual(cur.fetchone()[0], 1)
                cur.execute("""update public.fixtures set starting_at=now()-interval '1 hour',
                    status='FT',status_code='FT',home_score=2,away_score=1 where id=1001""")
        self.publish_p3_identity([], {"version": 1, "fixture_id": 1001, "status": "official_final",
                                      "source_observed_at": datetime.now(timezone.utc).isoformat()})
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select state,resolution_reason from public.fixture_odds_identity_observations order by id desc limit 1")
                self.assertEqual(cur.fetchone(), ("resolved", "official_final_no_odds"))
                cur.execute("select count(*) from public.fixture_odds_active_conflicts")
                self.assertEqual(cur.fetchone()[0], 0)
                cur.execute("select status,home_score,away_score from public.fixtures where id=1001")
                self.assertEqual(cur.fetchone(), ("FT", 2, 1))

    def identities(self) -> tuple[str, str, str]:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    select o.price_decimal::text, d.price_decimal::text,
                           v.price_decimal::text
                      from public.odds_outcomes o
                      join public.fixture_delivery_odds d on d.fixture_id=o.fixture_id
                      join public.odds_quote_verifications v on v.fixture_id=o.fixture_id
                     where o.fixture_id=1001
                """)
                return cur.fetchone()

    def test_failure_after_release_reconciliation_rolls_back_all_three(self) -> None:
        self.observation()
        with self.assertRaisesRegex(RuntimeError, "injected after release reconciliation"):
            self.publish(inject_after_reconcile=True)
        self.assertEqual(self.identities(), ("2.0", "2.0", "2.0"))
        self.assertTrue((self.spool / "pending" / "p2-test.json").exists())

    def test_monotonic_older_observation_rolls_back_all_three(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "update public.odds_quote_verifications set last_verified_at=now() "
                    "where fixture_id=1001"
                )
        self.observation(datetime.now(timezone.utc) - timedelta(hours=1))
        with self.assertRaisesRegex(RuntimeError, "exact quote evidence is incomplete"):
            self.publish()
        self.assertEqual(self.identities(), ("2.0", "2.0", "2.0"))
        self.assertTrue((self.spool / "pending" / "p2-test.json").exists())

    def publish_same_day_match(self, prices: dict[int, list[tuple]], *, event_day_offset: int = 0,
                               before_commit: str | None = None, prior_conflict: bool = False,
                               new_conflict: bool = False) -> None:
        """Publish through the real P3 checks. Fixture 1001 has no announced time.

        Its event is on the same date, or held back on another one.
        """
        from scripts.p3_identity_isolation import certify, schedule_holds, scope_sha256
        from tests.test_p3_same_day_kickoff import FakeProvider, certified, event, fetch, fixture

        day = (datetime.now(timezone.utc) + timedelta(days=5)).replace(hour=0, minute=0, second=0, microsecond=0)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("update public.fixtures set starting_at=%s where id=1001", (day.replace(tzinfo=None),))
        with sqlite3.connect(self.sqlite_db) as source:
            source.execute("update fixtures set starting_at=? where id=1001", (day.isoformat(),))
        header = self.csv_path.read_text().splitlines()[0]

        rows = fetch([fixture(1001, start=day.replace(tzinfo=None), league_id=384)],
                     FakeProvider([event(date=(day.replace(hour=18) + timedelta(days=event_day_offset)).isoformat())])
                     ).moneyline_coverage
        starts = {"1001": day.isoformat()}
        if new_conflict:
            with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
                cur.execute("select starting_at from public.fixtures where id=1002")
                start = cur.fetchone()[0]
            starts["1002"] = start.replace(tzinfo=timezone.utc).isoformat()
            rows += fetch([fixture(1002, "Porto", "Nacional", start=start, league_id=384)],
                          FakeProvider([event(901, "FC Porto", "CD Nacional",
                                              (start - timedelta(days=1)).isoformat() + "Z")])).moneyline_coverage
        for row in rows:
            row["league_id"] = 384
        self.assertEqual(rows[0]["matching_status"], "schedule_unconfirmed" if event_day_offset else "matched")
        report, scope, _ = certified(rows, starts, [] if event_day_offset else [1001])
        now = datetime.now(timezone.utc).isoformat()
        scope["observed_at"] = report["generated_at"] = now
        report.update(canonical_scope_sha256=scope_sha256(scope), identity_isolation_conflicts=[],
                      schedule_holds=schedule_holds(report, scope))
        if new_conflict:
            report["identity_isolation_conflicts"] = certify(report, scope, datetime.now(timezone.utc))
        paths = {name: self.root / f"{name}.json" for name in ("report", "scope", "retry")}
        paths["report"].write_text(json.dumps(report))
        paths["scope"].write_text(json.dumps(scope))
        paths["retry"].write_text(json.dumps(
            {"version": 1, "generated_at": now, "active_fixture_ids": [1001] if prior_conflict else [],
             "retry": {"fixture_id": 1001, "status": "in_p3_scope"} if prior_conflict else None}))
        self.csv_path.write_text("\n".join([header] + [
            f"{fixture_id},2,moneyline,{key},,{price},100,{kind},{who},{SOURCE_NEW}"
            for fixture_id, quotes in prices.items() for key, price, kind, who in quotes]) + "\n")
        context = AtomicOddsPublication("p3", self.url, self.sqlite_db, [384], self.spool)
        try:
            with patch.object(AtomicOddsPublication, "verify_writer_fd"), patch.object(
                    AtomicOddsPublication, "release_p3_writer_lock"):
                context.prepare()
            if before_commit:
                with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
                    cur.execute(before_commit)
            with patch.dict(os.environ, {
                "ODDS_SYNC_REPORT_PATH": str(paths["report"]),
                "ODDS_P3_SOURCE_SCOPE_REPORT": str(paths["scope"]),
                "ODDS_P3_ACTIVE_RETRY_REPORT": str(paths["retry"]),
            }):
                stage_and_upsert(self.url, self.csv_path, "test", [384], 0, 14, ["moneyline"],
                                 False, None, None, True, atomic_context=context)
            context.mark_committed()
            context.finalize()
        finally:
            context.close()

    def stored(self, table: str, fixture_id: int) -> list[tuple]:
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute(f"select selection_key, price_decimal::text from public.{table} "
                        "where fixture_id=%s order by selection_key", (fixture_id,))
            return cur.fetchall()

    QUOTES = [("home", "2.5", "team", 11), ("draw", "3.2", "draw", 0), ("away", "2.9", "team", 22)]
    PUBLISHED = [("away", "2.9"), ("draw", "3.2"), ("home", "2.5")]

    def test_p3_publishes_prices_for_a_same_day_match(self) -> None:
        self.observation()
        self.publish_same_day_match({1001: self.QUOTES})
        self.assertEqual(self.stored("odds_outcomes", 1001), self.PUBLISHED)
        self.assertEqual(self.stored("fixture_delivery_odds", 1001), self.PUBLISHED)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("select count(*) from public.fixture_odds_identity_observations")
            self.assertEqual(cur.fetchone()[0], 0)

    def test_p3_unpriced_same_day_match_does_not_block_other_fixtures(self) -> None:
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            for table in ("odds_outcomes", "odds_quote_verifications", "fixture_delivery_odds"):
                cur.execute(f"delete from public.{table} where fixture_id=1001")
            cur.execute("insert into public.fixtures(id,league_id,starting_at,status,status_code,home_team_id,away_team_id) "
                        "values(1002,384,now()+interval '2 days','NS','NS',11,22)")
            cur.execute("insert into public.fixture_delivery_schedule values(%s,1002,384)", (RELEASE,))
            self.addCleanup(self.remove_fixture, 1002)
        with sqlite3.connect(self.sqlite_db) as source:
            source.execute("insert into fixtures values(1002,384,?)",
                           ((datetime.now(timezone.utc) + timedelta(days=2)).isoformat(),))
        self.publish_same_day_match({1002: self.QUOTES})
        self.assertEqual(self.stored("odds_outcomes", 1002), self.PUBLISHED)
        self.assertEqual(self.stored("fixture_delivery_odds", 1002), self.PUBLISHED)
        self.assertEqual(self.stored("odds_outcomes", 1001), [])

    def add_priced_neighbour(self) -> None:
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("insert into public.fixtures(id,league_id,starting_at,status,status_code,home_team_id,away_team_id) "
                        "values(1002,384,now()+interval '2 days','NS','NS',11,22)")
            cur.execute("insert into public.fixture_delivery_schedule values(%s,1002,384)", (RELEASE,))
            self.addCleanup(self.remove_fixture, 1002)
        with sqlite3.connect(self.sqlite_db) as source:
            source.execute("insert into fixtures values(1002,384,?)",
                           ((datetime.now(timezone.utc) + timedelta(days=2)).isoformat(),))

    def assert_only_the_neighbour_is_priced(self) -> None:
        for table in ("odds_outcomes", "fixture_delivery_odds"):
            self.assertEqual(self.stored(table, 1001), [], table)
            self.assertEqual(self.stored(table, 1002), self.PUBLISHED, table)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            # The website hides a fixture that has a row here. A held one stays visible.
            cur.execute("select count(*) from public.fixture_odds_identity_observations")
            self.assertEqual(cur.fetchone()[0], 0)
            cur.execute("select count(*) from public.fixtures where id=1001")
            self.assertEqual(cur.fetchone()[0], 1)

    def test_p3_hold_removes_stored_prices_and_publishes_the_rest(self) -> None:
        self.assertNotEqual(self.stored("odds_outcomes", 1001), [])
        self.assertNotEqual(self.stored("fixture_delivery_odds", 1001), [])
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=-1)
        self.assert_only_the_neighbour_is_priced()

    def test_p3_hold_of_an_unpriced_fixture_publishes_the_rest(self) -> None:
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            for table in ("odds_outcomes", "odds_quote_verifications", "fixture_delivery_odds"):
                cur.execute(f"delete from public.{table} where fixture_id=1001")
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=1)
        self.assert_only_the_neighbour_is_priced()

    def test_p3_publishes_a_league_with_only_a_held_fixture(self) -> None:
        self.publish_same_day_match({}, event_day_offset=-1)
        self.assertEqual(self.stored("odds_outcomes", 1001), [])
        self.assertEqual(self.stored("fixture_delivery_odds", 1001), [])

    def test_p3_hold_survives_the_kickoff_being_announced_during_the_run(self) -> None:
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=-1, before_commit=
                                    "update public.fixtures set starting_at=starting_at - interval '6 hours' where id=1001")
        self.assert_only_the_neighbour_is_priced()

    def test_p3_hold_survives_scheduled_status_during_publication(self) -> None:
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=-1, before_commit=
                                    "update public.fixtures set status='SCHEDULED',status_code='SCHEDULED' where id=1001")
        self.assert_only_the_neighbour_is_priced()

    def test_p3_hold_survives_tba_status_during_publication(self) -> None:
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=-1, before_commit=
                                    "update public.fixtures set status='TBA',status_code='TBA' where id=1001")
        self.assert_only_the_neighbour_is_priced()

    def test_p3_hold_clears_old_prices_if_postponed_during_publication(self) -> None:
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=-1, before_commit=
                                    "update public.fixtures set status='POST',status_code='POSTPONED' where id=1001")
        self.assert_only_the_neighbour_is_priced()

    def seed_prior_conflict(self) -> None:
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("""insert into public.fixture_odds_identity_observations
                (fixture_id,league_id,state,source_starting_at,provider_event_id,provider_starting_at,
                 source_observed_at,provider_observed_at,source_scope_sha256,provider_report_sha256,next_retry_at)
                select id,league_id,'conflict',starting_at,900,starting_at-interval '1 day',
                       now(),now(),repeat('a',64),repeat('b',64),now() from public.fixtures where id=1001""")

    def test_p3_hold_resolves_prior_conflict_without_claiming_a_price(self) -> None:
        self.seed_prior_conflict()
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=-1, prior_conflict=True)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("select fixture_id from public.fixture_odds_active_conflicts")
            self.assertEqual(cur.fetchall(), [])
            cur.execute("select state,resolution_reason from public.fixture_odds_identity_observations order by id")
            self.assertEqual(cur.fetchall(), [("conflict", None), ("resolved", "schedule_unconfirmed")])
        for table in ("odds_outcomes", "fixture_delivery_odds"):
            self.assertEqual(self.stored(table, 1001), [])
            self.assertEqual(self.stored(table, 1002), self.PUBLISHED)

    def test_p3_hold_frees_the_single_conflict_slot(self) -> None:
        self.seed_prior_conflict()
        self.add_priced_neighbour()
        self.publish_same_day_match({}, event_day_offset=-1, prior_conflict=True, new_conflict=True)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("select fixture_id from public.fixture_odds_active_conflicts")
            self.assertEqual(cur.fetchall(), [(1002,)])

    def test_p3_hold_visibility_and_prices_roll_back_together(self) -> None:
        self.seed_prior_conflict()
        original = AtomicOddsPublication._record_p3_identity

        def fail_after_resolution(context):
            original(context)
            self.assertEqual(context.identity_report["resolved_fixture_ids"], [1001])
            raise RuntimeError("injected after resolution")

        with patch.object(AtomicOddsPublication, "_record_p3_identity", fail_after_resolution), \
                self.assertRaisesRegex(RuntimeError, "injected after resolution"):
            self.publish_same_day_match({}, event_day_offset=-1, prior_conflict=True)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("select fixture_id from public.fixture_odds_active_conflicts")
            self.assertEqual(cur.fetchall(), [(1001,)])
        self.assertEqual(self.identities(), ("2.0", "2.0", "2.0"))

    def test_near_hold_with_no_csv_rows_removes_prices_in_ordinary_delivery(self):
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("update public.fixtures set status='TBA',status_code='TBA' where id=1001")
        from scripts.export_odds_to_supabase_psql import prematch_holds
        with sqlite3.connect(self.sqlite_db) as db:
            self.assertEqual(prematch_holds(db), [])
            db.execute("create table odds_prematch_holds(fixture_id integer primary key)")
            db.execute("insert into odds_prematch_holds values(1001)")
            self.assertEqual(prematch_holds(db), [])  # a newer price supersedes the withdrawal
            db.execute("delete from odds_outcomes where fixture_id=1001")
            ids = [r["fixture_id"] for r in prematch_holds(db)]
            self.assertEqual(ids, [1001])
        self.csv_path.write_text(self.csv_path.read_text().splitlines()[0] + "\n")
        stage_and_upsert(self.url, self.csv_path, "test", [384], 0, 14, ["moneyline"],
                         False, None, None, True, held_fixture_ids=ids)
        with psycopg2.connect(self.url) as conn:
            reconcile(conn)
        self.assertEqual(self.stored("odds_outcomes",1001),[])
        self.assertEqual(self.stored("fixture_delivery_odds",1001),[])

    def test_p2_gap_from_nonempty_day_does_not_block_p3(self):
        from scripts import validate_moneyline_coverage as validator
        from tests.test_p3_same_day_kickoff import FakeProvider, event, fetch, fixture

        self.add_priced_neighbour()
        now = datetime.now(timezone.utc)
        start = (now + timedelta(hours=9)).replace(tzinfo=None)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("update public.fixtures set starting_at=%s where id=1002", (start,))
        result = fetch([fixture(1002, start=start, league_id=384, _prematch_lane="p2")],
                       FakeProvider([event(901, "Porto", "Nacional", start.isoformat()+"Z")]))
        row, = result.moneyline_coverage
        row["league_id"] = 384
        self.assertEqual(row["matching_status"], "provider_gap")
        path = Path(self.sqlite_db).parent / "p2-gap.json"
        path.write_text(json.dumps({"generated_at": now.isoformat(), "moneyline_coverage": [row]}))
        load = validator.load_provider_evidence

        def with_p2(paths, *args, **kwargs):
            return load([paths[0], str(path)], *args, **kwargs)

        self.observation()
        with patch.object(validator, "load_provider_evidence", side_effect=with_p2):
            self.publish_same_day_match({1001: self.QUOTES})
        self.assertEqual(self.stored("fixture_delivery_odds", 1001), self.PUBLISHED)
        self.assertEqual(self.stored("fixture_delivery_odds", 1002), [])

    def test_p2_hold_keeps_the_neighbour_in_p3_coverage_without_hiding_it(self):
        self.add_priced_neighbour()
        start = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(hours=9)
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("update public.fixtures set starting_at=%s + interval '15 minutes',status='TBA',status_code='TBA' where id=1002", (start.replace(tzinfo=None),))
        with sqlite3.connect(self.sqlite_db) as db:
            db.execute("update fixtures set starting_at=? where id=1002", (start.isoformat(),))
            db.execute("create table odds_prematch_holds(fixture_id integer primary key)")
            db.execute("insert into odds_prematch_holds values(1002)")
        self.observation()
        self.publish_same_day_match({1001: self.QUOTES})
        self.assertEqual(self.stored("fixture_delivery_odds", 1001), self.PUBLISHED)
        self.assertEqual(self.stored("fixture_delivery_odds", 1002), [])
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("select fixture_id from public.fixture_odds_active_conflicts")
            self.assertEqual(cur.fetchall(), [])

    def test_near_hold_delivery_after_kickoff_still_clears_unstarted_match(self):
        from scripts.export_odds_to_supabase_psql import prematch_holds
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("update public.fixtures set starting_at=now()-interval '5 minutes' where id=1001")
        with sqlite3.connect(self.sqlite_db) as db:
            db.execute("create table odds_prematch_holds(fixture_id integer primary key)")
            db.execute("insert into odds_prematch_holds values(1001)")
            db.execute("update fixtures set starting_at=datetime('now','-5 minutes') where id=1001")
            db.execute("delete from odds_outcomes where fixture_id=1001")
            ids = [r["fixture_id"] for r in prematch_holds(db)]
            self.assertEqual(ids, [1001])
        self.csv_path.write_text(self.csv_path.read_text().splitlines()[0] + "\n")
        stage_and_upsert(self.url, self.csv_path, "test", [384], 1, 14, ["moneyline"],
                         False, None, None, True, held_fixture_ids=ids)
        self.assertEqual(self.stored("odds_outcomes", 1001), [])

    def test_near_hold_cannot_delete_settled_history(self):
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("update public.fixtures set status='FT',status_code='FT',home_score=1,away_score=0 where id=1001")
        self.csv_path.write_text(self.csv_path.read_text().splitlines()[0] + "\n")
        stage_and_upsert(self.url, self.csv_path, "test", [384], 0, 14, ["moneyline"],
                         False, None, None, True, held_fixture_ids=[1001])
        self.assertEqual(self.stored("odds_outcomes", 1001), [("home", "2.0")])

    def test_p3_held_fixture_is_priced_again_once_the_dates_agree(self) -> None:
        self.add_priced_neighbour()
        self.publish_same_day_match({1002: self.QUOTES}, event_day_offset=-1)
        self.assert_only_the_neighbour_is_priced()
        self.observation()
        self.publish_same_day_match({1001: self.QUOTES, 1002: self.QUOTES})
        self.assertEqual(self.stored("odds_outcomes", 1001), self.PUBLISHED)
        self.assertEqual(self.stored("fixture_delivery_odds", 1001), self.PUBLISHED)

    def test_p3_refuses_a_report_whose_holds_were_changed(self) -> None:
        with patch("scripts.p3_identity_isolation.schedule_holds", return_value=[]), self.assertRaisesRegex(
                RuntimeError, "schedule holds differ"):
            self.publish_same_day_match({}, event_day_offset=-1)
        self.assertEqual(self.identities(), ("2.0", "2.0", "2.0"))

    def remove_fixture(self, fixture_id: int) -> None:
        with psycopg2.connect(self.url) as conn, conn.cursor() as cur:
            cur.execute("delete from public.fixtures where id=%s", (fixture_id,))

    def test_p3_moneyline_guard_blocks_partial_coverage(self) -> None:
        self.observation()
        context = AtomicOddsPublication(
            "p3", self.url, self.sqlite_db, [384], self.spool,
        )
        try:
            with patch.object(AtomicOddsPublication, "verify_writer_fd"), patch.object(
                AtomicOddsPublication, "release_p3_writer_lock"
            ):
                context.prepare()
            with patch.object(context, "_prepare_p3_identity"), self.assertRaisesRegex(RuntimeError, "moneyline coverage validation failed"):
                stage_and_upsert(
                    self.url, self.csv_path, "test", [384], 0, 14,
                    ["moneyline"], False, None, None, True,
                    atomic_context=context,
                )
        finally:
            context.close()
        self.assertEqual(self.identities(), ("2.0", "2.0", "2.0"))
        self.assertTrue((self.spool / "pending" / "p2-test.json").exists())

    def test_snapshot_freshness_uses_statement_time_after_transaction_ages(self) -> None:
        context = AtomicOddsPublication("delivery", self.url, self.sqlite_db, [384], self.spool)
        try:
            with context.connection.cursor() as cur:
                cur.execute("update public.fixtures set starting_at=clock_timestamp()+interval '1 hour' where id=1001")
                cur.execute("""
                    update public.odds_quote_verifications
                       set last_verified_at=clock_timestamp()-interval '2 hours'+interval '200 milliseconds'
                     where fixture_id=1001
                """)
                cur.execute("select pg_sleep(0.4)")
            context.capture_pre_usable()
            with context.connection.cursor() as cur:
                cur.execute("select count(*) from odds_pre_usable")
                self.assertEqual(cur.fetchone()[0], 0)
        finally:
            context.close()

    def test_final_freshness_uses_statement_time_after_transaction_ages(self) -> None:
        context = AtomicOddsPublication("delivery", self.url, self.sqlite_db, [384], self.spool)
        try:
            with context.connection.cursor() as cur:
                cur.execute("update public.fixtures set starting_at=clock_timestamp()+interval '1 hour' where id=1001")
            context.capture_pre_usable()
            with context.connection.cursor() as cur:
                cur.execute("select count(*) from odds_pre_usable")
                self.assertEqual(cur.fetchone()[0], 1)
                cur.execute("""
                    update public.odds_outcomes
                       set price_decimal=2.5, last_updated_at=%s where fixture_id=1001
                """, (SOURCE_NEW,))
                cur.execute("""
                    update public.odds_quote_verifications
                       set price_decimal=2.5, source_last_updated_at=%s,
                           last_verified_at=clock_timestamp()-interval '2 hours'+interval '200 milliseconds'
                     where fixture_id=1001
                """, (SOURCE_NEW,))
                cur.execute("select pg_sleep(0.4)")
            with self.assertRaisesRegex(RuntimeError, "without fresh exact evidence"):
                context._assert_prior_usable_remains_exact()
        finally:
            context.close()

    def test_other_player_same_fixture_line_does_not_poison_identity_check(self) -> None:
        """Exercise the defensive participant join even beyond today's raw key."""
        context = AtomicOddsPublication(
            "delivery", self.url, self.sqlite_db, [384], self.spool,
        )
        try:
            with context.connection.cursor() as cur:
                # The current raw index also prevents this duplicate key. Drop
                # it only inside this transaction to test the invariant if a
                # future source schema permits participant-aware raw keys.
                cur.execute("drop index public.odds_outcomes_identity")
                cur.execute("""
                    create temp table odds_pre_usable(
                      fixture_id bigint, bookmaker_id int, market_key text,
                      selection_key text, line_key numeric, price_decimal numeric,
                      last_updated_at timestamptz, starting_at timestamp,
                      participant_type text, participant_id bigint
                    ) on commit drop
                """)
                cur.execute("""
                    insert into odds_pre_usable values
                    (1001,2,'player_shots','over',4.5,2.0,%s,
                     now()+interval '12 hours','player',101)
                """, (SOURCE_OLD,))
                for player_id, price in ((101, 3.0), (202, 9.0)):
                    cur.execute("""
                        insert into public.odds_outcomes(
                          fixture_id,bookmaker_id,market_key,selection_key,line,
                          price_decimal,price_american,participant_type,
                          participant_id,last_updated_at
                        ) values(1001,2,'player_shots','over',4.5,%s,200,'player',%s,%s)
                    """, (price, player_id, SOURCE_NEW))
                cur.execute("""
                    insert into public.odds_quote_verifications values
                    (1001,2,'player_shots','over','player',101,4.5,3.0,%s,now(),'new-run-101')
                """, (SOURCE_NEW,))
            context._assert_prior_usable_remains_exact()
        finally:
            context.close()  # Rollback restores the production-shaped index.

    def test_success_publishes_all_three_then_archives(self) -> None:
        self.observation()
        self.publish()
        self.assertEqual(self.identities(), ("2.5", "2.5", "2.5"))
        self.assertTrue((self.spool / "processed" / "p2-test.json").exists())
        self.assertFalse((self.spool / "pending" / "p2-test.json").exists())

    def test_empty_complete_snapshot_can_remove_prior_usable_quote(self) -> None:
        self.csv_path.write_text(
            "fixture_id,bookmaker_id,market_key,selection_key,line,price_decimal,"
            "price_american,participant_type,participant_id,last_updated_at\n"
        )
        self.publish(complete_snapshot=True)
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("select count(*) from public.odds_outcomes where fixture_id=1001")
                self.assertEqual(cur.fetchone()[0], 0)

    def test_partial_complete_snapshot_preserves_independent_bookmaker(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    insert into public.odds_outcomes
                      (fixture_id,bookmaker_id,market_key,selection_key,line,
                       price_decimal,price_american,participant_type,participant_id,last_updated_at)
                    values (1001,2,'moneyline','away',null,3.0,200,'team',22,%s),
                           (1001,4,'moneyline','home',null,9.0,800,'team',11,%s)
                """, (SOURCE_OLD, SOURCE_OLD))
                cur.execute("""
                    insert into public.odds_quote_verifications values
                      (1001,2,'moneyline','away','team',22,-9999,3.0,%s,
                       now()-interval '10 minutes','old-run-away'),
                      (1001,4,'moneyline','home','team',11,-9999,9.0,%s,
                       now()-interval '10 minutes','independent-run')
                """, (SOURCE_OLD, SOURCE_OLD))
        self.observation()
        self.publish(complete_snapshot=True)
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    select bookmaker_id,selection_key,price_decimal::text
                    from public.odds_outcomes where fixture_id=1001
                    order by bookmaker_id,selection_key
                """)
                self.assertEqual(cur.fetchall(), [(2, "home", "2.5"), (4, "home", "9.0")])

    def test_complete_snapshot_deletes_bookmaker_scope_absent_from_stage(self) -> None:
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "insert into public.odds_outcomes(fixture_id,bookmaker_id,market_key,"
                    "selection_key,line,price_decimal,price_american,participant_type,"
                    "participant_id,last_updated_at) values"
                    "(1001,4,'moneyline','home',null,9.0,800,'team',11,%s)",
                    (SOURCE_OLD,),
                )

        with patch("scripts.export_odds_to_supabase_psql.shutil.which", return_value=None):
            counts = stage_and_upsert(
                self.url,
                self.csv_path,
                "snapshot-delete-test",
                [384],
                0,
                14,
                ["moneyline"],
                False,
                None,
                None,
                True,
                complete_snapshot=True,
                publication_bookmaker_ids=[2, 4],
            )

        self.assertEqual(counts["deleted_existing"], 1)
        with psycopg2.connect(self.url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "select bookmaker_id, price_decimal::text from public.odds_outcomes "
                    "where fixture_id=1001 order by bookmaker_id"
                )
                self.assertEqual(cur.fetchall(), [(2, "2.5")])


if __name__ == "__main__":
    unittest.main()
