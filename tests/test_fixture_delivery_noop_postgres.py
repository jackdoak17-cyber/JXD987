from __future__ import annotations

import os
import unittest
from datetime import date, datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import Json, execute_values

from scripts.refresh_fixture_delivery import (
    METRIC_MODES,
    METRIC_SEASON_SCOPES,
    METRIC_WINDOWS,
    bounded_release_pin_expires_at,
    record_verified_noop,
    validate_release_components,
    validate_schedule_projection,
    verify_fixture_source_freshness,
)


DATABASE_URL = os.environ.get("AUDIT04_FIXTURE_POSTGRES_URL")
UTC = timezone.utc
RELEASE_ID = "00000000-0000-4000-8000-000000000051"


@unittest.skipUnless(
    DATABASE_URL,
    "AUDIT04_FIXTURE_POSTGRES_URL is required for the isolated PostgreSQL replay",
)
class FixtureDeliveryNoopPostgresTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.conn = psycopg2.connect(DATABASE_URL)
        cls.conn.autocommit = True
        with cls.conn.cursor() as cur:
            cur.execute("select current_database()")
            database = str(cur.fetchone()[0])
            if not database.startswith("audit04_fixture_"):
                raise RuntimeError(
                    "refusing destructive fixture replay outside an audit04_fixture_ database"
                )
            cur.execute(
                """
                create schema operations;
                create table operations.pipeline_job_runs (
                  job_id text not null,
                  status text not null,
                  finished_at timestamptz not null
                );
                create table public.fixture_delivery_releases (
                  id uuid primary key,
                  status text not null,
                  health_checked_at timestamptz,
                  pin_expires_at timestamptz not null,
                  metadata jsonb not null default '{}'::jsonb
                );
                create table public.fixture_delivery_current_publication (
                  publication_key text primary key,
                  release_id uuid not null
                );
                create table public.fixture_delivery_refresh_runs (
                  id bigint generated always as identity primary key,
                  component text not null,
                  requested_start date not null,
                  requested_end date not null,
                  release_id uuid,
                  completed_at timestamptz,
                  status text,
                  rows_read integer,
                  rows_written integer,
                  rows_rejected integer,
                  rows_missing integer,
                  rejected_cup_rows integer,
                  source_watermark timestamptz,
                  error_message text,
                  metadata jsonb
                );
                create table public.fixture_delivery_schedule (
                  release_id uuid not null,
                  fixture_id bigint not null,
                  home_team_id bigint not null,
                  away_team_id bigint not null,
                  status text,
                  status_code text,
                  home_score integer,
                  away_score integer,
                  starting_at timestamptz,
                  primary key (release_id, fixture_id)
                );
                create table public.fixture_delivery_metrics (
                  release_id uuid not null,
                  fixture_id bigint not null,
                  team_id bigint not null,
                  side text not null,
                  metrics_window integer not null,
                  metrics_mode text not null,
                  season_scope text not null,
                  source_max_starting_at timestamptz,
                  primary key (
                    release_id, fixture_id, team_id, side,
                    metrics_window, metrics_mode, season_scope
                  )
                );
                create table public.fixture_delivery_odds (
                  release_id uuid not null,
                  fixture_id bigint not null
                );
                create function operations.fixture_odds_fingerprint(p_release_id uuid)
                returns table(row_count bigint, content_sha256 text, source_sha256 text)
                language sql stable as $$
                  select count(*)::bigint,
                    encode(sha256(convert_to(coalesce(jsonb_agg(fixture_id order by fixture_id)::text,'[]'),'UTF8')),'hex'),
                    encode(sha256(convert_to(coalesce(jsonb_agg(fixture_id order by fixture_id)::text,'[]'),'UTF8')),'hex')
                  from public.fixture_delivery_odds where release_id=p_release_id;
                $$;
                create table public.fixture_delivery_odds_receipts (
                  id bigint generated always as identity primary key,
                  release_id uuid not null, row_count bigint not null, content_sha256 text not null
                );
                """
            )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.conn.close()

    def setUp(self) -> None:
        fingerprint = {
            "version": 1,
            "algorithm_version": "fixture-delivery-v1",
            "sha256": "verified-semantic-snapshot",
            "requested_start": "2026-10-20",
            "requested_end": "2026-12-02",
        }
        with self.conn.cursor() as cur:
            cur.execute(
                """
                truncate public.fixture_delivery_odds_receipts,
                         operations.pipeline_job_runs,
                         public.fixture_delivery_refresh_runs,
                         public.fixture_delivery_odds,
                         public.fixture_delivery_metrics,
                         public.fixture_delivery_schedule,
                         public.fixture_delivery_current_publication,
                         public.fixture_delivery_releases restart identity;
                insert into operations.pipeline_job_runs values
                  ('run_p3_fixture_core_export', 'success', now() - interval '5 minutes');
                insert into public.fixture_delivery_releases
                  (id, status, health_checked_at, pin_expires_at, metadata)
                values (%s, 'published', now() - interval '3 hours',
                        now() - interval '1 hour',
                        jsonb_build_object('semantic_projection_fingerprint', %s::jsonb));
                insert into public.fixture_delivery_current_publication
                values ('fixtures', %s);
                insert into public.fixture_delivery_schedule values
                  (%s, 1001, 10, 20, 'NS', 'NS', null, null, '2026-12-01T15:00:00Z');
                """,
                (RELEASE_ID, Json(fingerprint), RELEASE_ID, RELEASE_ID),
            )
            metric_rows = [
                (RELEASE_ID, 1001, 10 if side == "home" else 20, side, window, mode, scope, None)
                for side in ("home", "away")
                for window in METRIC_WINDOWS
                for mode in METRIC_MODES
                for scope in METRIC_SEASON_SCOPES
            ]
            execute_values(
                cur,
                "insert into public.fixture_delivery_metrics values %s",
                metric_rows,
            )
            cur.execute(
                """
                insert into public.fixture_delivery_odds_receipts
                  (release_id,row_count,content_sha256)
                select %s, row_count, content_sha256
                  from operations.fixture_odds_fingerprint(%s::uuid)
                """,
                (RELEASE_ID, RELEASE_ID),
            )

    def test_verified_noop_renews_same_complete_release_without_projection_writes(self) -> None:
        source = [{"id": 1001, "status": "NS", "status_code": "NS", "home_score": None, "away_score": None}]
        report = {"components": {}}
        fingerprint = {
            "version": 1,
            "algorithm_version": "fixture-delivery-v1",
            "sha256": "verified-semantic-snapshot",
            "requested_start": "2026-10-20",
            "requested_end": "2026-12-02",
        }
        with self.conn.cursor() as cur:
            freshness = verify_fixture_source_freshness(cur, 540)
            validate_schedule_projection(cur, source, RELEASE_ID)
            counts = validate_release_components(
                cur,
                RELEASE_ID,
                [1001],
            )
            source_verified_at = datetime.fromisoformat(freshness["verified_at"])
            for interval_hours in (1, 2):
                record_verified_noop(
                    cur,
                    RELEASE_ID,
                    date(2026, 10, 20),
                    date(2026, 12, 2),
                    1,
                    1,
                    fingerprint,
                    freshness,
                    counts,
                    bounded_release_pin_expires_at(
                        freshness,
                        now=source_verified_at + timedelta(hours=interval_hours),
                    ),
                    report,
                )
        with self.conn.cursor() as cur:
            cur.execute(
                """
                select p.release_id::text, r.pin_expires_at > now(),
                       r.metadata->'semantic_projection_fingerprint',
                       count(*) filter (where rr.rows_written = 0),
                       count(*)
                  from public.fixture_delivery_current_publication p
                  join public.fixture_delivery_releases r on r.id = p.release_id
                  join public.fixture_delivery_refresh_runs rr on rr.release_id = r.id
                 where p.publication_key = 'fixtures'
                 group by p.release_id, r.pin_expires_at, r.metadata
                """
            )
            release_id, lease_current, stored_fingerprint, zero_writes, run_count = cur.fetchone()
        self.assertEqual(release_id, RELEASE_ID)
        self.assertTrue(lease_current)
        self.assertEqual(stored_fingerprint, fingerprint)
        self.assertEqual((zero_writes, run_count), (6, 6))
        self.assertTrue(report["verified_noop"])
        self.assertEqual(report["projection_rows_written"], 0)
        self.assertEqual(report["projection_rows_verified"]["metrics"], 88)
        with self.conn.cursor() as cur:
            cur.execute("""
                select component, metadata->'retained_rows'
                from public.fixture_delivery_refresh_runs
                where release_id = %s and rows_written = 0
                order by component, id desc
            """, (RELEASE_ID,))
            retained = {component: int(rows) for component, rows in cur.fetchall()}
        self.assertEqual(retained, {"schedule": 1, "metrics": 88, "odds": 0})

    def test_same_count_odds_mutation_cannot_issue_noop_receipt(self) -> None:
        with self.conn.cursor() as cur:
            cur.execute("insert into public.fixture_delivery_odds values (%s, 1001)", (RELEASE_ID,))
            cur.execute("""
                update public.fixture_delivery_odds_receipts r
                   set (row_count, content_sha256) =
                       (select row_count, content_sha256
                        from operations.fixture_odds_fingerprint(%s::uuid))
                 where r.release_id = %s
            """, (RELEASE_ID, RELEASE_ID))
            cur.execute("select pin_expires_at from public.fixture_delivery_releases where id=%s", (RELEASE_ID,))
            before_pin = cur.fetchone()[0]
            cur.execute("update public.fixture_delivery_odds set fixture_id=1002 where release_id=%s", (RELEASE_ID,))
            cur.execute("select count(*) from public.fixture_delivery_refresh_runs where release_id=%s", (RELEASE_ID,))
            before_runs = cur.fetchone()[0]
            with self.assertRaisesRegex(RuntimeError, "changed after its receipt"):
                record_verified_noop(cur, RELEASE_ID, date(2026, 10, 20), date(2026, 12, 2),
                    1, 1, {}, {}, {"schedule": 1, "metrics": 88, "odds": 1},
                    datetime.now(UTC) + timedelta(hours=2), {"components": {}})
            cur.execute("select pin_expires_at from public.fixture_delivery_releases where id=%s", (RELEASE_ID,))
            self.assertEqual(cur.fetchone()[0], before_pin)
            cur.execute("select count(*) from public.fixture_delivery_refresh_runs where release_id=%s", (RELEASE_ID,))
            self.assertEqual(cur.fetchone()[0], before_runs)

    def test_noop_cannot_create_a_missing_receipt_or_renew_a_changed_projection(self) -> None:
        with self.conn.cursor() as cur:
            cur.execute("select pin_expires_at from public.fixture_delivery_releases where id=%s", (RELEASE_ID,))
            before = cur.fetchone()[0]
            cur.execute("delete from public.fixture_delivery_odds_receipts where release_id=%s", (RELEASE_ID,))
            with self.assertRaisesRegex(RuntimeError, "receipt missing"):
                record_verified_noop(cur, RELEASE_ID, date(2026, 10, 20), date(2026, 12, 2),
                    1, 1, {}, {}, {"schedule": 1, "metrics": 88, "odds": 0},
                    datetime.now(UTC) + timedelta(hours=2), {"components": {}})
            cur.execute("select pin_expires_at from public.fixture_delivery_releases where id=%s", (RELEASE_ID,))
            self.assertEqual(cur.fetchone()[0], before)
            cur.execute("insert into public.fixture_delivery_odds_receipts (release_id,row_count,content_sha256) values (%s,0,%s)",
                (RELEASE_ID, "0" * 64))
            with self.assertRaisesRegex(RuntimeError, "changed after its receipt"):
                record_verified_noop(cur, RELEASE_ID, date(2026, 10, 20), date(2026, 12, 2),
                    1, 1, {}, {}, {"schedule": 1, "metrics": 88, "odds": 0},
                    datetime.now(UTC) + timedelta(hours=2), {"components": {}})
            cur.execute("select pin_expires_at from public.fixture_delivery_releases where id=%s", (RELEASE_ID,))
            self.assertEqual(cur.fetchone()[0], before)

    def test_stale_source_cannot_renew_the_release(self) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                "update operations.pipeline_job_runs set finished_at = now() - interval '541 minutes'"
            )
            cur.execute(
                "select pin_expires_at from public.fixture_delivery_releases where id = %s",
                (RELEASE_ID,),
            )
            before = cur.fetchone()[0]
            with self.assertRaisesRegex(RuntimeError, "stale"):
                verify_fixture_source_freshness(cur, 540)
            cur.execute(
                "select pin_expires_at from public.fixture_delivery_releases where id = %s",
                (RELEASE_ID,),
            )
            after = cur.fetchone()[0]
        self.assertEqual(after, before)

        report = {"components": {}}
        fingerprint = {
            "version": 1,
            "algorithm_version": "fixture-delivery-v1",
            "sha256": "verified-semantic-snapshot",
            "requested_start": "2026-10-20",
            "requested_end": "2026-12-02",
        }
        with self.conn.cursor() as cur:
            cur.execute(
                "insert into operations.pipeline_job_runs values "
                "('run_p3_fixture_core_export', 'success', now())"
            )
            freshness = verify_fixture_source_freshness(cur, 540)
            validate_schedule_projection(
                cur,
                [{"id": 1001, "status": "NS", "status_code": "NS", "home_score": None, "away_score": None}],
                RELEASE_ID,
            )
            counts = validate_release_components(cur, RELEASE_ID, [1001])
            record_verified_noop(
                cur,
                RELEASE_ID,
                date(2026, 10, 20),
                date(2026, 12, 2),
                1,
                1,
                fingerprint,
                freshness,
                counts,
                bounded_release_pin_expires_at(freshness),
                report,
            )
            cur.execute(
                "select pin_expires_at from public.fixture_delivery_releases where id = %s",
                (RELEASE_ID,),
            )
            recovered = cur.fetchone()[0]
        self.assertGreater(recovered, before)
        self.assertTrue(report["verified_noop"])
        self.assertEqual(report["projection_rows_written"], 0)

    def test_verified_noop_preserves_longer_reader_retention_pin(self) -> None:
        report = {"components": {}}
        fingerprint = {
            "version": 1,
            "algorithm_version": "fixture-delivery-v1",
            "sha256": "verified-semantic-snapshot",
            "requested_start": "2026-10-20",
            "requested_end": "2026-12-02",
        }
        with self.conn.cursor() as cur:
            cur.execute(
                "update public.fixture_delivery_releases "
                "set pin_expires_at = now() + interval '8 hours' "
                "where id = %s returning pin_expires_at",
                (RELEASE_ID,),
            )
            reader_pin = cur.fetchone()[0]
            freshness = verify_fixture_source_freshness(cur, 540)
            validate_schedule_projection(
                cur,
                [{"id": 1001, "status": "NS", "status_code": "NS", "home_score": None, "away_score": None}],
                RELEASE_ID,
            )
            counts = validate_release_components(cur, RELEASE_ID, [1001])
            record_verified_noop(
                cur, RELEASE_ID, date(2026, 10, 20), date(2026, 12, 2),
                1, 1, fingerprint, freshness, counts,
                bounded_release_pin_expires_at(freshness), report,
            )
            cur.execute(
                "select pin_expires_at from public.fixture_delivery_releases where id = %s",
                (RELEASE_ID,),
            )
            retained_pin = cur.fetchone()[0]
        self.assertEqual(retained_pin, reader_pin)
        self.assertEqual(report["pin_expires_at"], reader_pin.isoformat())

    def test_persisted_non_prematch_sources_cannot_be_published_or_renewed(self) -> None:
        with self.conn.cursor() as cur:
            for source in ("2026-12-01T14:59:59Z", "2026-12-01T15:00:00Z", "2026-12-01T15:01:00Z"):
                with self.subTest(source=source):
                    cur.execute(
                        "update public.fixture_delivery_metrics set source_max_starting_at = %s",
                        (source,),
                    )
                    if source == "2026-12-01T14:59:59Z":
                        validate_release_components(cur, RELEASE_ID, [1001])
                    else:
                        with self.assertRaisesRegex(RuntimeError, "non-prematch history"):
                            validate_release_components(cur, RELEASE_ID, [1001])

    def test_incomplete_projection_is_not_eligible_for_renewal(self) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                "delete from public.fixture_delivery_metrics where ctid in "
                "(select ctid from public.fixture_delivery_metrics limit 1)"
            )
            with self.assertRaisesRegex(RuntimeError, "metrics identity mismatch"):
                validate_release_components(cur, RELEASE_ID, [1001])


if __name__ == "__main__":
    unittest.main()
