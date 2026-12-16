from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import psycopg2
from psycopg2.extras import Json
import pytest

from scripts import refresh_fixture_delivery as publisher
from scripts import fixture_source_generation as generation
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

    @classmethod
    def utcnow(cls):
        return NOW.replace(tzinfo=None)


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
                id uuid primary key default gen_random_uuid(), created_at timestamptz default now(),
                job_id text, job_name text, status text, started_at timestamptz,
                finished_at timestamptz, duration_ms integer, release_id text, evidence_summary text,
                evidence jsonb not null default '{}'::jsonb check(jsonb_typeof(evidence)='object')
            );
            create table fixture_stats_quality_exclusions(
                fixture_id bigint primary key, league_id bigint, season_id bigint,
                exclusion_type text, reason text, source text, evidence jsonb,
                next_review_at timestamptz, last_checked_at timestamptz, updated_at timestamptz
            );
            create table fixture_detail_snapshots(
                id bigint generated always as identity primary key, fixture_id bigint,
                payload jsonb, fetched_at timestamptz, last_seen_at timestamptz
            );
            create table leagues(id bigint primary key, name text, image_path text);
            create table teams(id bigint primary key, name text, short_code text, image_path text);
            create table fixtures(
                id bigint primary key, starting_at timestamptz, status text, status_code text,
                league_id bigint, season_id bigint, home_team_id bigint, away_team_id bigint,
                home_score integer, away_score integer, home_ht_score integer, away_ht_score integer,
                provider_placeholder boolean, provider_participant_placeholder boolean, provider_observed_at timestamptz,
                lineup_confirmed boolean,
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
            -- A disposable receipt ledger for the fixture publisher tests.
            -- Exact production digest semantics have their own migration tests.
            create function operations.fixture_odds_fingerprint(target uuid)
            returns table(row_count bigint, content_sha256 text, source_sha256 text)
            language sql stable as $$
                select count(*), encode(sha256(convert_to(coalesce(jsonb_agg(
                    to_jsonb(o) order by fixture_id,bookmaker_id,market_key,selection_key,
                    participant_type,participant_id,line_key)::text, '[]'),'UTF8')), 'hex'),
                    encode(sha256(convert_to(coalesce(jsonb_agg(
                    source_last_updated_at order by fixture_id,bookmaker_id,market_key,selection_key,
                    participant_type,participant_id,line_key)::text, '[]'),'UTF8')), 'hex')
                from public.fixture_delivery_odds o where release_id=target
            $$;
            create table public.fixture_delivery_odds_receipts(
                id bigint generated always as identity primary key,
                release_id uuid not null references fixture_delivery_releases on delete cascade,
                version integer not null, kind text not null, row_count bigint not null,
                content_sha256 text not null, source_sha256 text not null, source_ref text not null,
                source_watermark timestamptz, rows_written bigint not null, write_txid bigint not null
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
              operations.pipeline_job_runs, fixture_detail_snapshots, fixture_stats_quality_exclusions cascade;
            insert into leagues values (8,'Premier League',null),(82,'Bundesliga',null),(779,'Major League Soccer',null);
            insert into teams values (10,'Home',null,null),(20,'Away',null,null),(30,'Resolved home',null,null),
              (40,'Resolved away',null,null),(260131,'TBC',null,'team_placeholder.png');
        """)
        cur.execute("insert into operations.pipeline_job_runs(job_id,status,finished_at) values ('run_p3_fixture_core_export','failure',%s)", (NOW,))
        for row in [fixture(), fixture(102, 82), incident()]:
            cur.execute("""insert into fixtures(id,starting_at,status,status_code,league_id,season_id,
                home_team_id,away_team_id,home_score,away_score,home_ht_score,away_ht_score,
                provider_placeholder,provider_participant_placeholder,provider_observed_at)
                values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""", tuple(row.get(key) for key in (
                    "id","starting_at","status","status_code","league_id","season_id",
                    "home_team_id","away_team_id","home_score","away_score","home_ht_score","away_ht_score",
                    "provider_placeholder","provider_participant_placeholder","provider_observed_at",
                )))
    certify(db)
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


def certify(db, *, kind="primary", at=NOW, start=START, end=END, leagues=None):
    leagues = leagues or [8, 82, 779]
    with db.cursor() as cur:
        rows = generation.read_source(cur, str(start), str(end), leagues)
        proof = {
            "version": 1, "complete": True, "time_basis": "UTC", "leagues": leagues,
            "requested_start": str(start), "requested_end": str(end),
            "started_at": (at - timedelta(seconds=30)).isoformat(),
            "completed_at": (at - timedelta(seconds=1)).isoformat(),
            "fixture_ids": [row["id"] for row in rows],
            "collections": [{"requested_start": str(start), "requested_end": str(end),
                             "complete": True, "page_count": 1, "rows": len(rows)}],
        }
        result = generation.build_generation(cur, proof, rows, kind, now=at, runtime_release="isolated-test")
        generation.record_generation(cur, result)
        return result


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
        cur.execute("update fixtures set home_team_id=30,away_team_id=40,provider_placeholder=false,provider_participant_placeholder=false where id=19914176")
    certify(db, at=NOW + timedelta(seconds=1))
    recovered = run()
    assert recovered["published"] and recovered["schedule_quality"]["quarantined_rows"] == 0
    assert query(db, "select fixture_id from fixture_delivery_schedule where release_id=%s order by fixture_id", (recovered["release_id"],)) == [(101,), (102,), (19914176,)]


def test_failure_after_schedule_write_keeps_pointer_and_audit_survives(db):
    previous = run()
    with db.cursor() as cur:
        cur.execute("update fixtures set starting_at=starting_at+interval '1 hour' where id=101")
    source = certify(db, at=NOW + timedelta(seconds=1))
    with patch.object(publisher, "write_metrics", side_effect=RuntimeError("injected metrics failure")):
        with pytest.raises(RuntimeError, match="injected metrics failure"):
            run()
    assert query(db, "select release_id::text from fixture_delivery_current_publication") == [(previous["release_id"],)]
    failed = query(db, "select id::text,metadata,error_message from fixture_delivery_releases where status='failed'")[0]
    assert failed[1]["failure_stage"] == "metrics_write"
    assert failed[1]["schedule_quality"]["quarantined_rows"] == 1
    assert "injected metrics failure" in failed[2]
    assert query(db, "select count(*) from fixture_delivery_schedule where release_id=%s", (failed[0],)) == [(0,)]
    assert query(db, "select count(*) from operations.pipeline_job_runs where evidence->'fixture_source_generation'->>'generation_id'=%s",
                 (source["generation_id"],)) == [(1,)]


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
    certify(db, at=NOW + timedelta(seconds=1))
    report = run()
    assert report["schedule_quality"]["source_rows"] == 1
    assert report["schedule_quality"]["quarantined"][0]["reason"] == "missing_participant_metadata"
    assert report["schedule_quality"]["state"] == "degraded"


def test_unexplained_prior_fixture_loss_preserves_current_release(db):
    previous = run()
    with db.cursor() as cur:
        cur.execute("delete from fixtures where id=101")
    certify(db, at=NOW + timedelta(seconds=1))
    with pytest.raises(RuntimeError, match="lost previously published identities"):
        run()
    assert query(db, "select release_id::text from fixture_delivery_current_publication") == [(previous["release_id"],)]
    failure = query(db, "select metadata->>'failure_stage' from fixture_delivery_releases where status='failed'")
    assert failure == [("schedule_validation",)]


def test_concurrent_raw_change_cannot_borrow_generation_freshness(db):
    previous = run()
    with db.cursor() as cur:
        cur.execute("update fixtures set starting_at=starting_at+interval '1 hour' where id=101")
    with pytest.raises(RuntimeError, match="source changed after generation") as failure:
        run()
    assert generation.is_recoverable_source_drift_report(failure.value.fixture_delivery_report)
    assert query(db, "select release_id::text from fixture_delivery_current_publication") == [(previous["release_id"],)]
    exact = certify(db, at=NOW + timedelta(seconds=1))
    recovered = run()
    assert recovered["release_id"] != previous["release_id"]
    assert recovered["source_freshness"]["generation_id"] == exact["generation_id"]
    assert query(db, """
        select s.starting_at = f.starting_at
        from fixture_delivery_current_publication p
        join fixture_delivery_schedule s on s.release_id = p.release_id
        join fixtures f on f.id = s.fixture_id
        where s.fixture_id = 101
    """) == [(True,)]


def test_compatible_fallback_wins_despite_primary_wrapper_failure(db):
    source = certify(db, kind="fallback", at=NOW + timedelta(seconds=1))
    result = run()
    assert result["source_freshness"]["job_id"] == "run_fixture_core_fallback_source"
    assert result["source_freshness"]["generation_id"] == source["generation_id"]
    assert query(db, "select status from operations.pipeline_job_runs where job_id='run_p3_fixture_core_export'") == [("failure",)]


def test_incompatible_newer_fallback_does_not_hide_compatible_primary(db):
    certify(db, kind="fallback", at=NOW + timedelta(seconds=1), end=END - timedelta(days=1))
    result = run()
    assert result["source_freshness"]["job_id"] == "run_p3_fixture_core_source"


def test_no_legacy_wrapper_or_inline_timestamp_can_certify_new_generation(db, monkeypatch):
    with db.cursor() as cur:
        cur.execute("delete from operations.pipeline_job_runs where job_id='run_p3_fixture_core_source'")
        cur.execute("update operations.pipeline_job_runs set status='success'")
    with pytest.raises(RuntimeError, match="no compatible complete source generation"):
        run()
    monkeypatch.setenv("FIXTURE_DELIVERY_SOURCE_REFRESHED_AT", NOW.isoformat())
    with pytest.raises(RuntimeError, match="timestamp cannot replace complete source generation"):
        run()


def test_generation_dense_scopes_include_verified_empty_and_content_hash(db):
    source = certify(db)
    assert len(source["scopes"]) == 3 * (END - START).days
    assert source["source_rows"] == sum(scope["rows"] for scope in source["scopes"]) == 3
    assert any(scope["rows"] == 0 and scope["league_id"] == 779 for scope in source["scopes"])
    assert len(source["content_sha256"]) == 64


def test_real_core_export_keeps_started_unscored_ns_and_commits_generation(db, tmp_path, monkeypatch):
    from scripts import export_to_supabase as exporter

    local_path = tmp_path / "source.sqlite"
    local = sqlite3.connect(local_path)
    local.executescript("""
      create table seasons(id integer primary key,league_id integer,name text,start_date text,end_date text,is_current integer);
      create table rounds(id integer,league_id integer,season_id integer,stage_id integer,name text,starting_at text,
        ending_at text,is_current integer,games_in_current_week integer,finished integer);
      create table teams(id integer primary key,name text,short_code text,image_path text,country_id integer,founded integer);
      create table fixtures(id integer primary key,league_id integer,season_id integer,starting_at text,status text,status_code text,
        home_team_id integer,away_team_id integer,home_score integer,away_score integer,lineup_confirmed integer,extra text);
      insert into teams(id,name) values(10,'Home'),(20,'Away'),(260131,'TBC');
    """)
    rows = [fixture(season_id=1,starting_at=NOW-timedelta(hours=3)), fixture(102,82,season_id=2), incident()]
    rows[2].update(starting_at=NOW-timedelta(hours=2), season_id=3)
    for row in rows:
        local.execute("insert into seasons values(?,?,?,'2026-01-01','2027-01-01',1)",
                      (row["season_id"],row["league_id"],"Current"))
        local.execute("insert into fixtures values(?,?,?,?,?,?,?,?,?,?,null,'{}')", tuple(
            row[key].replace(tzinfo=None).isoformat(sep=" ") if key == "starting_at" else row[key]
            for key in ["id","league_id","season_id","starting_at","status","status_code",
                        "home_team_id","away_team_id","home_score","away_score"]))
    local.commit()
    # The old rolling selection skips this still-unresolved, already-started
    # fixture; the provider's explicit generation manifest must retain it.
    with patch.object(exporter, "datetime", FixedDatetime):
        assert 19914176 not in {row["id"] for row in exporter.fetch_fixtures(local, [1,2,3], 44, 3)}
    local.close()
    retrieval = {
        "version":1,"complete":True,"time_basis":"UTC","leagues":[8,82,779],
        "requested_start":str(START),"requested_end":str(END),
        "started_at":(NOW-timedelta(seconds=30)).isoformat(),
        "completed_at":(NOW-timedelta(seconds=1)).isoformat(),
        "fixture_ids":[101,102,19914176],
        "collections":[{"requested_start":str(START),"requested_end":str(END),"complete":True,"page_count":1,"rows":3}],
    }
    refresh_path, report_path = tmp_path / "refresh.json", tmp_path / "export.json"
    refresh_path.write_text(json.dumps({"refresh_only":True,"errors":[],"fixture_source_retrieval":retrieval}))
    monkeypatch.setattr(exporter,"DB_PATH",str(local_path))
    monkeypatch.setattr(exporter,"SUPABASE_DB_URL",DATABASE_URL)
    monkeypatch.setattr(exporter,"SUPABASE_URL","https://isolated.invalid")
    monkeypatch.setattr(exporter,"SUPABASE_KEY","isolated-test")
    monkeypatch.setattr(exporter,"get_remote_table_columns",lambda _: set(generation.CORE_FIELDS))
    original_upsert = exporter.upsert_table
    monkeypatch.setattr(exporter,"upsert_table",lambda table, values, conflict, dry:
                        original_upsert(table,values,conflict,dry) if table=="fixtures" else (len(values),0))
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    monkeypatch.setattr(sys,"argv",["export_to_supabase.py","--strict","--leagues","8,82,779",
        "--fixture-core-only","--skip-odds-snapshots","--skip-odds-outcomes","--skip-prune",
        "--source-generation-refresh-report",str(refresh_path),"--source-generation-kind","fallback",
        "--report-json",str(report_path)])
    exporter.main()
    report = json.loads(report_path.read_text())
    assert report["fixtures_exported"] == report["fixture_source_generation"]["export"]["readback_rows"] == 3
    assert query(db,"select starting_at from fixtures where id=19914176") == [(NOW-timedelta(hours=2),)]
    selected = run()
    assert selected["source_freshness"]["generation_id"] == report["fixture_source_generation"]["generation_id"]
    assert selected["schedule_quality"]["quarantined"][0]["kickoff_passed"] is True

    # The ordinary 15-minute settlement exporter now updates completed core,
    # without another 44-day retrieval or advancing its original deadline.
    halftime = {"scores":[{"description":"1ST_HALF","score":{"participant":"home","goals":1}},
                          {"description":"1ST_HALF","score":{"participant":"away","goals":0}}]}
    with sqlite3.connect(local_path) as local:
        local.execute("update fixtures set status='FT',status_code='FT',home_score=2,away_score=1,extra=? where id=101",
                      (json.dumps(halftime),))
    monkeypatch.setattr(exporter,"datetime",FixedDatetime)
    monkeypatch.setattr(sys,"argv",["export_to_supabase.py","--strict","--leagues","8,82,779",
        "--days-back","2","--upcoming-days","0","--fixture-core-only","--skip-prune",
        "--report-json",str(report_path)])
    exporter.main()
    assert query(db,"select status,home_score,away_score,home_ht_score,away_ht_score from fixtures where id=101") == [("FT",2,1,1,0)]
    successor = run()
    evidence = successor["source_freshness"]
    assert evidence["generation_id"] == selected["source_freshness"]["generation_id"]
    assert evidence["verified_at"] == selected["source_freshness"]["verified_at"]
    assert evidence["content_sha256"] == selected["source_freshness"]["content_sha256"]
    assert evidence["current_content_sha256"] != evidence["content_sha256"]
    assert evidence["source_revision"]["content_sha256"] == evidence["current_content_sha256"]
    assert successor["pin_expires_at"] == selected["pin_expires_at"]


def core_write(db, fixture_id=101, **changes):
    with db.cursor() as cur:
        rows = generation.read_source(cur,str(START),str(END),[8,82,779])
    return {**next(row for row in rows if row["id"]==fixture_id), **changes}


def test_revision_publisher_retries_contention_and_postponed_reversal(db, monkeypatch):
    from scripts.export_to_supabase import upsert_fixture_core

    monkeypatch.setattr(generation, "datetime", FixedDatetime)
    args = ("--on-source-revision", "--skip-if-publication-active",
            "--min-publish-interval-seconds", "3600")
    baseline = run()
    assert run(*args)["skip_reason"] == "no_pending_source_revision"


    def write_status(status, code, fixture_id=101):
        row = core_write(db, fixture_id=fixture_id, status=status, status_code=code)
        with psycopg2.connect(DATABASE_URL) as conn:
            upsert_fixture_core(conn, [row])

    write_status("POST", "POSTPONED")
    with psycopg2.connect(DATABASE_URL) as active, active.cursor() as cur:
        publisher.lock_refresh_publication_session(cur)
        assert run(*args)["skip_reason"] == "publication_active"
        cur.execute("select pg_advisory_unlock_all()")

    with patch.object(publisher, "write_metrics", side_effect=RuntimeError("injected failure")):
        with pytest.raises(RuntimeError, match="injected failure"):
            run(*args)
    assert query(db, "select release_id::text from fixture_delivery_current_publication") == [(baseline["release_id"],)]

    postponed = run(*args)
    assert postponed["published"]
    assert postponed["material_source_revision_pending"]
    assert query(db, "select status from fixture_delivery_schedule where release_id=%s and fixture_id=101",
                 (postponed["release_id"],)) == []
    assert run(*args)["skip_reason"] == "no_pending_source_revision"

    write_status("1ST", "INPLAY_1ST_HALF")
    write_status("1ST", "INPLAY_1ST_HALF", fixture_id=102)
    resumed = run(*args)
    assert resumed["published"] and resumed["release_id"] != postponed["release_id"]
    assert query(db, "select status from fixture_delivery_schedule where release_id=%s and fixture_id=101",
                 (resumed["release_id"],)) == [("1ST",)]
    assert run(*args)["skip_reason"] == "no_pending_source_revision"

    score_only = core_write(db, fixture_id=102, home_score=1, away_score=0)
    with psycopg2.connect(DATABASE_URL) as conn:
        upsert_fixture_core(conn, [score_only])
    scoreboard = run(*args)
    assert scoreboard["published"], scoreboard
    assert query(db, "select home_score,away_score from fixture_delivery_schedule where release_id=%s and fixture_id=102",
                 (scoreboard["release_id"],)) == [(1, 0)]

    halftime_only = core_write(db, fixture_id=102, home_ht_score=1, away_ht_score=0)
    with psycopg2.connect(DATABASE_URL) as conn:
        upsert_fixture_core(conn, [halftime_only])
    assert run(*args)["skip_reason"] == "no_pending_source_revision"


def test_postponement_score_can_publish_while_stats_remain_quarantined(db):
    from scripts.export_to_supabase import upsert_fixture_core

    row = core_write(db, status="FT", status_code="FT", home_score=1, away_score=0)
    start = row["starting_at"]
    sides = ("home", "away")
    payload = {
        "id": row["id"], "league_id": row["league_id"], "season_id": row["season_id"],
        "starting_at": start.isoformat(), "state": {"developer_name": "FT"},
        "participants": [{"id": row[f"{side}_team_id"], "meta": {"location": side}} for side in sides],
        "scores": [{"fixture_id": row["id"], "participant_id": row[f"{side}_team_id"], "type_id": 1525,
                    "score": {"participant": side, "goals": score}} for side, score in zip(sides, (1, 0))],
    }

    def capture(data, minutes):
        with db.cursor() as cur:
            observed = start + timedelta(minutes=minutes)
            cur.execute("insert into fixture_detail_snapshots(fixture_id,payload,fetched_at,last_seen_at) "
                        "values (%s,%s,%s,%s)", (row["id"], Json(data), observed, observed))

    def export():
        with psycopg2.connect(DATABASE_URL) as conn:
            upsert_fixture_core(conn, [row])
        return query(db, "select home_score,away_score from fixtures where id=101")

    with db.cursor() as cur:
        cur.execute("insert into fixture_stats_quality_exclusions "
                    "(fixture_id,exclusion_type,evidence,last_checked_at) values "
                    "(101,'provider_unavailable',%s,%s)",
                    (Json({"provider_status": "POST"}), start - timedelta(days=1)))
    capture(payload, 120)
    assert export() == [(None, None)]
    capture({**payload, "starting_at": (start + timedelta(days=1)).isoformat()}, 135)
    assert export() == [(None, None)]
    capture({**payload, "status": "POST"}, 150)
    assert export() == [(None, None)]
    capture({**payload, "statistics": [{"id": 100}]}, 165)
    assert export() == [(None, None)]
    capture({**payload, "statistics": [{"id": 200}]}, 180)
    assert export() == [(1, 0)]
    assert export() == [(1, 0)]
    assert query(db, "select exclusion_type from fixture_stats_quality_exclusions where fixture_id=101") == [
        ("provider_unavailable",)
    ]
    with db.cursor() as cur:
        cur.execute("delete from fixture_detail_snapshots where fixture_id=101")
        cur.execute("delete from fixture_stats_quality_exclusions where fixture_id=101")


def test_unconfirmed_lineup_export_cannot_replay_stale_core_status(db, monkeypatch):
    from pathlib import Path

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from scripts import sync_confirmed_lineups as lineups

    query(db, "update fixtures set lineup_confirmed=true where id in (101,102) returning id")
    current = core_write(db)
    stale_postponement = {**current, "status": "POST", "status_code": "POSTPONED", "lineup_confirmed": False}
    rescheduled = core_write(db, fixture_id=102)
    rescheduled["starting_at"] -= timedelta(hours=1)
    rows = [stale_postponement, rescheduled]
    for row in rows:
        row["starting_at"] = row["starting_at"].replace(tzinfo=None).isoformat()

    monkeypatch.setattr(lineups, "SUPABASE_DB_URL", DATABASE_URL)
    monkeypatch.setattr(lineups, "require_env", lambda _: None)
    monkeypatch.setattr(lineups, "get_conn", lambda: None)
    monkeypatch.setattr(lineups, "ensure_tables_exist", lambda *_: None)
    monkeypatch.setattr(lineups, "fetch_fixtures_by_ids", lambda *_: rows)
    monkeypatch.setattr(lineups, "fetch_teams", lambda *_: [])
    monkeypatch.setattr(lineups, "fetch_fixture_players_by_ids", lambda *_: [])
    monkeypatch.setattr(lineups, "fetch_players", lambda *_: [])
    with patch.object(lineups, "upsert_table") as upsert:
        lineups.export_confirmed_lineups([101, 102], [], dry_run=False)
        upsert.assert_any_call("fixtures", [], "id", False)
    assert query(db, "select id,status,lineup_confirmed from fixtures where id in (101,102) order by id") == [
        (101, "NS", False), (102, "NS", True),
    ]


def test_unproven_score_drift_cannot_be_laundered_by_a_later_legitimate_export(db,monkeypatch):
    from scripts.export_to_supabase import upsert_fixture_core
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    previous=run()
    with db.cursor() as cur:
        cur.execute("update fixtures set home_score=99 where id=102")
    with psycopg2.connect(DATABASE_URL) as conn:
        upsert_fixture_core(conn,[core_write(db,status="FT",status_code="FT",home_score=2,away_score=1)])
    assert query(db,"select count(*) from operations.pipeline_job_runs where job_id=%s",(generation.REVISION_JOB_ID,)) == [(0,)]
    with pytest.raises(RuntimeError,match="source changed after generation"):
        run()
    assert query(db,"select release_id::text from fixture_delivery_current_publication") == [(previous["release_id"],)]


def test_legitimate_identity_change_commits_raw_but_requires_complete_retrieval(db,monkeypatch):
    from scripts.export_to_supabase import upsert_fixture_core
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    with psycopg2.connect(DATABASE_URL) as conn:
        upsert_fixture_core(conn,[core_write(db,away_team_id=30)])
    assert query(db,"select away_team_id from fixtures where id=101") == [(30,)]
    assert query(db,"select count(*) from operations.pipeline_job_runs where job_id=%s",(generation.REVISION_JOB_ID,)) == [(0,)]
    with pytest.raises(RuntimeError,match="source changed after generation"):
        run()
    certify(db,at=NOW+timedelta(seconds=1))
    assert run()["published"]


def test_core_mutation_and_revision_audit_rollback_together(db,monkeypatch):
    from scripts import export_to_supabase as exporter
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    original=exporter.finish_core_revision
    def fail_after_audit(*args,**kwargs):
        original(*args,**kwargs)
        raise RuntimeError("failure after revision audit before commit")
    monkeypatch.setattr(exporter,"finish_core_revision",fail_after_audit)
    with psycopg2.connect(DATABASE_URL) as conn:
        with pytest.raises(RuntimeError,match="after revision audit"):
            exporter.upsert_fixture_core(conn,[core_write(db,status="FT",status_code="FT",home_score=2,away_score=1)])
    assert query(db,"select status,home_score from fixtures where id=101") == [("NS",None)]
    assert query(db,"select count(*) from operations.pipeline_job_runs where job_id=%s",(generation.REVISION_JOB_ID,)) == [(0,)]
    assert run()["published"]


def test_unknown_concurrent_writer_is_detected_before_revision_commit(db,monkeypatch):
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    with psycopg2.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            contexts=generation.begin_core_revision(cur)
            # Deliberately bypass the common fence in another connection.
            with db.cursor() as outside:
                outside.execute("update fixtures set home_ht_score=99 where id=102")
            cur.execute("update fixtures set home_score=1 where id=101")
            with pytest.raises(ValueError,match="unaccounted core mutation"):
                generation.finish_core_revision(cur,contexts,[{"id":101,"home_score":1}],"fixture_core_export")
        conn.rollback()
    assert query(db,"select home_score from fixtures where id=101") == [(None,)]
    assert query(db,"select count(*) from operations.pipeline_job_runs where job_id=%s",(generation.REVISION_JOB_ID,)) == [(0,)]
    with pytest.raises(RuntimeError,match="source changed after generation"):
        run()


def test_two_core_writers_serialize_and_uuid_order_cannot_choose_old_revision(db,monkeypatch):
    from scripts.export_to_supabase import upsert_fixture_core
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    second=core_write(db,status="FT",status_code="FT",home_score=2,away_score=1)
    def follow():
        with psycopg2.connect(DATABASE_URL,application_name="fixture_revision_second") as conn:
            upsert_fixture_core(conn,[second])
    with psycopg2.connect(DATABASE_URL) as first,ThreadPoolExecutor(max_workers=1) as executor:
        with first.cursor() as cur:
            contexts=generation.begin_core_revision(cur)
            cur.execute("update fixtures set home_score=1 where id=101")
            pending=executor.submit(follow)
            for _ in range(100):
                blocked=query(db,"select count(*) from pg_stat_activity where application_name='fixture_revision_second' and wait_event='advisory'")[0][0]
                if blocked:
                    break
                time.sleep(.01)
            assert blocked == 1 and not pending.done()
            generation.finish_core_revision(cur,contexts,[{"id":101,"home_score":1}],"fixture_core_export")
        first.commit()
        pending.result(timeout=5)
    revisions=query(db,"select evidence->'fixture_source_revision' from operations.pipeline_job_runs where job_id=%s order by (evidence->'fixture_source_revision'->>'sequence')::integer",(generation.REVISION_JOB_ID,))
    assert len(revisions)==2
    assert revisions[1][0]["parent_revision_id"]==revisions[0][0]["revision_id"]
    assert revisions[1][0]["parent_content_sha256"]==revisions[0][0]["content_sha256"]
    assert revisions[0][0]["recorded_at"]==revisions[1][0]["recorded_at"]
    # Match the real UUID schema and make the newer audit ID sort first/last
    # opposite to chronological order; only the explicit sequence is valid.
    with db.cursor() as cur:
        cur.execute("update operations.pipeline_job_runs set id='ffffffff-ffff-ffff-ffff-ffffffffffff' where evidence->'fixture_source_revision'->>'sequence'='1'")
        cur.execute("update operations.pipeline_job_runs set id='00000000-0000-0000-0000-000000000001' where evidence->'fixture_source_revision'->>'sequence'='2'")
    evidence=run()["source_freshness"]
    assert evidence["source_revision"]["revision_id"]==revisions[1][0]["revision_id"]
    assert evidence["verified_at"]==NOW.isoformat()


def test_revision_preserves_original_absolute_source_deadline(db,monkeypatch):
    from scripts.export_to_supabase import upsert_fixture_core
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    with db.cursor() as cur:
        cur.execute("delete from operations.pipeline_job_runs")
    original=certify(db,at=NOW-timedelta(minutes=530))
    with psycopg2.connect(DATABASE_URL) as conn:
        upsert_fixture_core(conn,[core_write(db,status="FT",status_code="FT",home_score=2,away_score=1)])
    result=run()
    assert result["source_freshness"]["verified_at"]==original["completed_at"]
    assert result["pin_expires_at"]==(NOW+timedelta(minutes=10)).isoformat()
    with db.cursor() as cur,pytest.raises(RuntimeError,match="unverified"):
        generation.select_generation(cur,datetime.combine(START,datetime.min.time(),timezone.utc),
                                     datetime.combine(END,datetime.min.time(),timezone.utc),[8,82,779],540,
                                     now=NOW+timedelta(minutes=11))


def test_revision_hashing_is_batched_once_per_scope_not_per_fixture(db,monkeypatch):
    from scripts.export_to_supabase import upsert_fixture_core
    monkeypatch.setattr(generation,"datetime",FixedDatetime)
    with db.cursor() as cur:
        cur.execute("""insert into fixtures(id,starting_at,status,status_code,league_id,season_id,
            home_team_id,away_team_id) select value,'2026-12-18','NS','NS',8,26720,10,20
            from generate_series(1000,2999) value""")
    for _ in range(4):
        certify(db)
    with db.cursor() as cur:
        rows=generation.read_source(cur,str(START),str(END),[8,82,779])
    writes=[{**row,"status":"FT","status_code":"FT","home_score":1,"away_score":0} for row in rows if 1000<=row["id"]<3000]
    read=generation.read_source
    started=time.perf_counter()
    with patch.object(generation,"read_source",wraps=read) as reads:
        with psycopg2.connect(DATABASE_URL) as conn:
            upsert_fixture_core(conn,writes)
    elapsed=time.perf_counter()-started
    assert reads.call_count==2
    print(f"revision benchmark: 2,003-row scope, 2,000 writes/four batches, two reads, {elapsed:.3f}s")


@pytest.mark.parametrize("shared",[False,True])
def test_source_fence_preserves_tighter_timeout_and_restores_after_contention(db,shared):
    with psycopg2.connect(DATABASE_URL) as blocker,psycopg2.connect(DATABASE_URL) as waiter:
        with blocker.cursor() as held:
            generation.lock_source_writes(held)
        with waiter.cursor() as cur:
            cur.execute("set local lock_timeout='40ms'")
            cur.execute("savepoint before_fence")
            started=time.perf_counter()
            with pytest.raises(psycopg2.errors.LockNotAvailable):
                generation.lock_source_writes(cur,shared=shared)
            assert time.perf_counter()-started < 2
            cur.execute("rollback to savepoint before_fence")
            cur.execute("select current_setting('lock_timeout')")
            assert cur.fetchone()==("40ms",)
            blocker.rollback()
            generation.lock_source_writes(cur,shared=shared)
            cur.execute("select current_setting('lock_timeout')")
            assert cur.fetchone()==("40ms",)
            waiter.rollback()
            cur.execute("set local lock_timeout='0'")
            generation.lock_source_writes(cur,shared=shared)
            cur.execute("select current_setting('lock_timeout')")
            assert cur.fetchone()==("0",)


def test_source_fence_caps_infinite_default_when_contended(db):
    with psycopg2.connect(DATABASE_URL) as blocker,psycopg2.connect(DATABASE_URL) as waiter:
        with blocker.cursor() as held:
            generation.lock_source_writes(held)
        with waiter.cursor() as cur:
            cur.execute("set local lock_timeout='0'")
            cur.execute("savepoint before_fence")
            started=time.perf_counter()
            with pytest.raises(psycopg2.errors.LockNotAvailable):
                generation.lock_source_writes(cur,shared=True)
            assert 4.5 <= time.perf_counter()-started < 8
            cur.execute("rollback to savepoint before_fence")
            cur.execute("select current_setting('lock_timeout')")
            assert cur.fetchone()==("0",)


def add_quote(db, selection="home", participant=10):
    with db.cursor() as cur:
        cur.execute("""insert into odds_outcomes(fixture_id,bookmaker_id,market_key,selection_key,
            participant_type,participant_id,line,price_decimal,price_american,last_updated_at)
            values(101,2,'moneyline',%s,'team',%s,null,2.5,150,%s)""", (selection,participant,NOW))


def raise_sql_component_error(cur, code="57014"):
    assert code in {"57014","55P03","40P01","23514"}
    cur.execute("do $$ begin raise exception 'injected component fault' using errcode = '" + code + "'; end $$")


@pytest.mark.parametrize("code,reason", [("57014","query_timeout"),("55P03","lock_timeout"),("40P01","deadlock")])
def test_optional_metrics_partial_write_rolls_back_but_schedule_and_odds_publish(db, code, reason):
    add_quote(db)
    original = publisher.write_metrics
    def partial_then_fail(cur, *args):
        original(cur, *args)
        raise_sql_component_error(cur, code)
    with patch.object(publisher,"write_metrics",side_effect=partial_then_fail):
        result = run("--allow-degraded-components")
    assert result["published"]
    assert result["delivery_components"] == {
        "version":1,"schedule":{"state":"ready","rows":2},
        "metrics":{"state":"unavailable","rows":0,"reason_code":reason},
        "odds":{"state":"ready","rows":1},
    }
    assert query(db,"select count(*) from fixture_delivery_metrics where release_id=%s",(result["release_id"],)) == [(0,)]
    audit = query(db,"select status,rows_written,metadata from fixture_delivery_refresh_runs where release_id=%s and component='metrics'",(result["release_id"],))[0]
    assert audit[0:2] == ("failed",0)
    assert audit[2]["component_state"] == "unavailable" and audit[2]["sqlstate"] == code
    assert audit[2]["reason_code"] == reason
    assert query(db,"select metadata->'delivery_components' from fixture_delivery_releases where id=%s",(result["release_id"],)) == [(result["delivery_components"],)]


def test_metrics_history_timeout_is_local_but_corrupt_history_is_fatal(db):
    def timeout(cur, *_):
        raise_sql_component_error(cur)
    with patch.object(publisher,"all_completed_fixtures",side_effect=timeout):
        result = run("--allow-degraded-components")
    assert result["delivery_components"]["metrics"]["state"] == "unavailable"
    with patch.object(publisher,"all_completed_fixtures",side_effect=RuntimeError("unknown history corruption")):
        with pytest.raises(RuntimeError,match="unknown history corruption"):
            run("--allow-degraded-components")
    assert query(db,"select release_id::text from fixture_delivery_current_publication") == [(result["release_id"],)]


def test_both_optional_components_can_be_unavailable_without_partial_rows(db):
    add_quote(db)
    original_metrics, original_odds = publisher.write_metrics, publisher.write_odds
    def fail_metrics(cur,*args):
        original_metrics(cur,*args)
        raise_sql_component_error(cur)
    def fail_odds(cur,*args):
        original_odds(cur,*args)
        raise_sql_component_error(cur,"55P03")
    with patch.object(publisher,"write_metrics",side_effect=fail_metrics),patch.object(publisher,"write_odds",side_effect=fail_odds):
        result=run("--allow-degraded-components")
    assert result["delivery_components"]["schedule"] == {"state":"ready","rows":2}
    for component in ("metrics","odds"):
        assert result["delivery_components"][component]["state"] == "unavailable"
        assert query(db,f"select count(*) from fixture_delivery_{component} where release_id=%s",(result["release_id"],)) == [(0,)]


@pytest.mark.parametrize("enabled,code", [(False,"57014"),(True,"23514")])
def test_disabled_gate_or_integrity_error_aborts_candidate(db,enabled,code):
    previous=run()
    with db.cursor() as cur:
        cur.execute("update fixtures set starting_at=starting_at+interval '1 hour' where id=101")
    certify(db,at=NOW+timedelta(seconds=1))
    def fail(cur,*_):
        raise_sql_component_error(cur,code)
    with patch.object(publisher,"write_metrics",side_effect=fail):
        with pytest.raises(psycopg2.Error):
            run(*(["--allow-degraded-components"] if enabled else []))
    assert query(db,"select release_id::text from fixture_delivery_current_publication") == [(previous["release_id"],)]


def test_odds_outage_is_not_refilled_in_place_and_recovery_builds_new_release(db):
    from scripts.reconcile_fixture_delivery_odds import reconcile
    add_quote(db)
    original=publisher.write_odds
    def fail(cur,*args):
        original(cur,*args)
        raise_sql_component_error(cur)
    with patch.object(publisher,"write_odds",side_effect=fail):
        degraded=run("--allow-degraded-components")
    with psycopg2.connect(DATABASE_URL) as conn:
        observation=reconcile(conn)
    assert observation["release_count"] == 0 and observation["inserted_rows"] == 0
    recovered=run("--allow-degraded-components","--skip-if-publication-active","--min-publish-interval-seconds","3600")
    assert recovered["published"] and recovered["release_id"] != degraded["release_id"]
    assert recovered["semantic_projection_fingerprint"] == degraded["semantic_projection_fingerprint"]
    assert recovered["delivery_components"]["odds"] == {"state":"ready","rows":1}
    assert query(db,"select count(*) from fixture_delivery_odds where release_id=%s",(degraded["release_id"],)) == [(0,)]
    # Preserve existing ready-quote reconciliation, with matching manifest count.
    add_quote(db,"away",20)
    with psycopg2.connect(DATABASE_URL) as conn:
        observation=reconcile(conn)
    assert observation["release_count"] == 1
    assert query(db,"select odds_rows,(metadata->'delivery_components'->'odds'->>'rows')::integer from fixture_delivery_releases where id=%s",(recovered["release_id"],)) == [(2,2)]
    assert query(db,"select count(*) from fixture_delivery_odds where release_id=%s",(degraded["release_id"],)) == [(0,)]


def test_actual_statement_timeout_rolls_back_component_and_restores_budgets(db,monkeypatch):
    monkeypatch.setenv("FIXTURE_DELIVERY_OPTIONAL_STATEMENT_TIMEOUT_MS","20")
    conn=psycopg2.connect(DATABASE_URL)
    try:
        with conn.cursor() as cur:
            cur.execute("select current_setting('statement_timeout'),current_setting('lock_timeout')")
            original=cur.fetchone()
            result,error=publisher.optional_component_operation(cur,"odds",lambda:cur.execute("select pg_sleep(0.1)"),enabled=True)
            assert result is None and error["reason_code"] == "query_timeout"
            cur.execute("select current_setting('statement_timeout'),current_setting('lock_timeout')")
            assert cur.fetchone() == original
    finally:
        conn.rollback()
        conn.close()

