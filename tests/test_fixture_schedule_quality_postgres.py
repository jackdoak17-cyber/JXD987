from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from unittest.mock import patch

import psycopg2
from psycopg2.extras import Json
import pytest

from scripts import refresh_fixture_delivery as publisher
from tests.test_fixture_schedule_quality import START, END, NOW, fixture, incident


DATABASE_URL = os.environ.get("FIXTURE_QUALITY_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="isolated FIXTURE_QUALITY_POSTGRES_URL required")


class FixedDatetimeMeta(type):
    def __instancecheck__(cls, instance):
        return isinstance(instance, datetime)


class FixedDatetime(datetime, metaclass=FixedDatetimeMeta):
    @classmethod
    def now(cls, tz=None):
        return NOW if tz is not None else NOW.replace(tzinfo=None)


@pytest.fixture(scope="module")
def db():
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("select current_database()")
        if not cur.fetchone()[0].startswith("audit04_fixture_quality_"):
            raise RuntimeError("refusing fixture replay outside an audit04_fixture_quality_ database")
        cur.execute("""
            create schema operations;
            create table operations.pipeline_job_runs (
                job_id text, status text, finished_at timestamptz
            );
            create table leagues(id bigint primary key, name text, image_path text);
            create table teams(id bigint primary key, name text, short_code text, image_path text);
            create table fixtures(
                id bigint primary key, starting_at timestamptz, status text, status_code text,
                league_id bigint, season_id bigint, home_team_id bigint, away_team_id bigint,
                home_score integer, away_score integer, home_ht_score integer, away_ht_score integer,
                updated_at timestamptz default now()
            );
            create table fixture_delivery_releases(
                id uuid primary key, requested_start date, requested_end date,
                status text default 'building', created_at timestamptz default now(),
                published_at timestamptz, health_checked_at timestamptz,
                pin_expires_at timestamptz default now() + interval '2 hours',
                failed_at timestamptz, error_message text, source_watermark timestamptz,
                schedule_rows integer, metrics_rows integer, odds_rows integer,
                metadata jsonb not null default '{}'::jsonb
            );
            create table fixture_delivery_current_publication(
                publication_key text primary key, release_id uuid references fixture_delivery_releases,
                updated_at timestamptz default now()
            );
            create table fixture_delivery_refresh_runs(
                id uuid primary key default gen_random_uuid(), component text,
                requested_start date, requested_end date, release_id uuid,
                status text default 'running', completed_at timestamptz,
                rows_read integer, rows_written integer, rows_rejected integer,
                rows_missing integer, rejected_cup_rows integer, source_watermark timestamptz,
                error_message text, metadata jsonb
            );
            create table fixture_delivery_schedule(
                release_id uuid references fixture_delivery_releases,
                fixture_id bigint, fixture_date date, starting_at timestamptz,
                status text, status_code text, league_id bigint, season_id bigint,
                home_team_id bigint not null, away_team_id bigint not null,
                home_score integer, away_score integer,
                league_name text not null, league_logo text,
                home_team_name text not null, home_team_short_code text, home_team_image_path text,
                away_team_name text not null, away_team_short_code text, away_team_image_path text,
                source_updated_at timestamptz, published_at timestamptz default now(),
                primary key(release_id, fixture_id),
                constraint fixture_delivery_schedule_distinct_teams check(home_team_id <> away_team_id)
            );
            create table fixture_delivery_metrics(
                release_id uuid references fixture_delivery_releases, fixture_id bigint,
                team_id bigint, side text, metrics_window integer, metrics_mode text,
                season_scope text, metrics jsonb, source_max_starting_at timestamptz,
                computed_at timestamptz default now(),
                primary key(release_id, fixture_id, team_id, side, metrics_window, metrics_mode, season_scope)
            );
            create table fixture_delivery_odds(
                release_id uuid references fixture_delivery_releases, fixture_id bigint,
                bookmaker_id bigint, market_key text, selection_key text,
                participant_type text, participant_id bigint, line numeric, line_key numeric,
                price_decimal numeric, price_american numeric,
                source_last_updated_at timestamptz, observed_at timestamptz,
                primary key(release_id,fixture_id,bookmaker_id,market_key,selection_key,participant_type,participant_id,line_key)
            );
            create table odds_outcomes(
                fixture_id bigint, bookmaker_id bigint, market_key text, selection_key text,
                participant_type text, participant_id bigint, line numeric,
                price_decimal numeric, price_american numeric, last_updated_at timestamptz
            );
            create function fixture_delivery_gc() returns integer language sql as 'select 0';
        """)
    yield conn
    conn.close()


@pytest.fixture(autouse=True)
def reset(db):
    with db.cursor() as cur:
        cur.execute("""
            truncate fixture_delivery_current_publication, fixture_delivery_refresh_runs,
              fixture_delivery_odds, fixture_delivery_metrics, fixture_delivery_schedule,
              fixture_delivery_releases, fixtures, teams, leagues, odds_outcomes,
              operations.pipeline_job_runs cascade;
            insert into leagues values (8,'Premier League',null),(82,'Bundesliga',null),(779,'Major League Soccer',null);
            insert into teams values (10,'Home',null,null),(20,'Away',null,null),(30,'Resolved home',null,null),
              (40,'Resolved away',null,null),(260131,'TBC',null,'team_placeholder.png');
        """)
        cur.execute("insert into operations.pipeline_job_runs values ('run_p3_fixture_core_export','success',%s)", (NOW,))
        for row in [fixture(), fixture(102, 82), incident()]:
            cur.execute("""insert into fixtures(id,starting_at,status,status_code,league_id,season_id,
                home_team_id,away_team_id,home_score,away_score,home_ht_score,away_ht_score)
                values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""", tuple(row[key] for key in (
                    "id","starting_at","status","status_code","league_id","season_id",
                    "home_team_id","away_team_id","home_score","away_score","home_ht_score","away_ht_score",
                )))
    with patch.object(publisher, "connection", side_effect=lambda: psycopg2.connect(DATABASE_URL)), patch.object(publisher, "datetime", FixedDatetime):
        yield


def run(*extra):
    return publisher.run(publisher.build_parser().parse_args([
        "--start-date", str(START), "--end-date", str(END), "--leagues", "8,82,779", *extra,
    ]))


def query(db, statement, args=()):
    with db.cursor() as cur:
        cur.execute(statement, args)
        return cur.fetchall()


def test_incident_constraint_reproduced_then_valid_leagues_publish_and_reenter(db):
    # Prove that the actual database rejects the same raw row as production.
    original = psycopg2.connect(DATABASE_URL)
    with original.cursor() as cur:
        release_id = publisher.create_release(cur, START, END)
        with pytest.raises(psycopg2.errors.CheckViolation) as caught:
            publisher.upsert_schedule(cur, [incident()], START, END, release_id)
        assert caught.value.diag.constraint_name == "fixture_delivery_schedule_distinct_teams"
    original.rollback()
    original.close()

    result = run()
    assert result["published"] and result["schedule_quality"]["quarantined_rows"] == 1
    assert query(db, "select fixture_id from fixture_delivery_schedule order by fixture_id") == [(101,), (102,)]
    assert query(db, "select home_team_id,away_team_id from fixtures where id=19914176") == [(260131,260131)]
    assert query(db, "select count(*) from fixture_delivery_metrics")[0][0] == 2 * 2 * 11 * 2 * 2
    quality = query(db, "select metadata->'schedule_quality' from fixture_delivery_releases where id=%s", (result["release_id"],))[0][0]
    assert quality == result["schedule_quality"]
    assert query(db, "select count(*) from pg_constraint where conname='fixture_delivery_schedule_distinct_teams'") == [(1,)]

    unchanged = run()
    assert unchanged["verified_noop"] and unchanged["release_id"] == result["release_id"]
    assert unchanged["components"]["schedule"]["rows_rejected"] == 1
    with db.cursor() as cur:
        cur.execute("update fixtures set home_team_id=30,away_team_id=40 where id=19914176")
    recovered = run()
    assert recovered["published"] and recovered["schedule_quality"]["quarantined_rows"] == 0
    assert query(db, "select fixture_id from fixture_delivery_schedule where release_id=%s order by fixture_id", (recovered["release_id"],)) == [(101,), (102,), (19914176,)]


def test_failure_after_schedule_write_keeps_pointer_and_audit_survives(db):
    previous = run()
    with db.cursor() as cur:
        cur.execute("update fixtures set starting_at=starting_at+interval '1 hour' where id=101")
    with patch.object(publisher, "write_metrics", side_effect=RuntimeError("injected metrics failure")):
        with pytest.raises(RuntimeError, match="injected metrics failure"):
            run()
    assert query(db, "select release_id::text from fixture_delivery_current_publication") == [(previous["release_id"],)]
    failed = query(db, "select id::text,metadata,error_message from fixture_delivery_releases where status='failed'")[0]
    assert failed[1]["failure_stage"] == "metrics_write"
    assert failed[1]["schedule_quality"]["quarantined_rows"] == 1
    assert "injected metrics failure" in failed[2]
    assert query(db, "select count(*) from fixture_delivery_schedule where release_id=%s", (failed[0],)) == [(0,)]


def test_assessment_has_no_release_projection_or_heartbeat_writes(db):
    report = run("--assess-only")
    assert report["assessed_only"] and report["accepted_fixture_ids"] == [101,102]
    for table in ["fixture_delivery_releases", "fixture_delivery_refresh_runs", "fixture_delivery_schedule", "fixture_delivery_current_publication"]:
        assert query(db, f"select count(*) from {table}") == [(0,)]


def test_missing_dimension_is_quarantined_and_not_hidden_by_join(db):
    with db.cursor() as cur:
        cur.execute("delete from fixtures where id=19914176")
        cur.execute("delete from teams where id=10")
        cur.execute("delete from fixtures where id=102")
    report = run()
    assert report["schedule_quality"]["source_rows"] == 1
    assert report["schedule_quality"]["quarantined"][0]["reason"] == "missing_participant_metadata"
    assert report["schedule_quality"]["state"] == "degraded"


def test_unexplained_prior_fixture_loss_preserves_current_release(db):
    previous = run()
    with db.cursor() as cur:
        cur.execute("delete from fixtures where id=101")
    with pytest.raises(RuntimeError, match="lost previously published identities"):
        run()
    assert query(db, "select release_id::text from fixture_delivery_current_publication") == [(previous["release_id"],)]
    failure = query(db, "select metadata->>'failure_stage' from fixture_delivery_releases where status='failed'")
    assert failure == [("schedule_validation",)]

