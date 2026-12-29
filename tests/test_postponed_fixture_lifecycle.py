"""Offline lifecycle replays using real discovery, staging and atomic publication.

The PostgreSQL cluster is disposable and created by this suite. Default to a
Unix socket; isolated executors can opt into loopback TCP. No supplied database
URL or project credentials are used.
"""
from __future__ import annotations

import copy
import getpass
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import tempfile
import time
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import psycopg2
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from jxd.models import Base, Fixture, FixturePlayer, FixturePlayerStatistic, FixtureStatistic
from jxd.sync import SyncService
from scripts import postmatch_fixture_detail_delivery as delivery
from scripts.export_to_supabase import atomic_fixture_detail_publish, upsert_fixture_core
from scripts.export_to_supabase import fetch_fixtures, upsert_season_metadata
from scripts.refresh_fixture_delivery import is_hidden

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = 19745046


def connect_owned_postgres(url: str, data: Path):
    """Prove the target is this suite's temporary cluster before any DDL."""
    with pytest.MonkeyPatch.context() as clean_env:
        for name in tuple(os.environ):
            if name.startswith("PG") or name in {
                "DATABASE_URL", "SUPABASE_DB_URL", "SUPABASE_DB_URL_SESSION",
            }:
                clean_env.delenv(name)
        conn = psycopg2.connect(url)
        try:
            with conn.cursor() as cur:
                cur.execute("select current_setting('data_directory'), inet_server_addr()")
                data_dir, server_addr = cur.fetchone()
            assert Path(data_dir).resolve() == data.resolve()
            assert server_addr is None or (os.environ.get("JXD_TEST_POSTGRES_TCP") == "1" and server_addr == "127.0.0.1")
        except BaseException:
            conn.close()
            raise
        return conn


@pytest.mark.parametrize("status", ["POST", "POSTP", "POSTPONED"])
def test_rolling_core_export_delivers_past_postponements_within_history_window(status):
    from datetime import timedelta

    conn = sqlite3.connect(":memory:")
    conn.execute("""create table fixtures(id int, league_id int, season_id int, starting_at text,
        status text, status_code text, home_team_id int, away_team_id int, home_score int,
        away_score int, lineup_confirmed bool, extra text)""")
    now = datetime.utcnow()
    for fixture_id, days, state in ((1, 1, status), (2, 10, status), (3, 1, "NS")):
        conn.execute("insert into fixtures values(?,8,10,?,?,?,101,202,null,null,0,null)",
                     (fixture_id, (now - timedelta(days=days)).isoformat(sep=" "), state, state))
    try:
        rows = fetch_fixtures(conn, [10], days_back=2, upcoming_days=30)
        assert [row["id"] for row in rows] == [1]
        assert rows[0]["home_score"] is None and rows[0]["away_score"] is None
    finally:
        conn.close()


@pytest.mark.parametrize("workflow,count", [
    ("sync_recent.yml", 2), ("gather_premier_league_data.yml", 1), ("golden_checks.yml", 1),
])
def test_rest_only_export_workflows_wire_the_existing_session_secret(workflow, count):
    # Pin the source configuration contract without adding a YAML dependency.
    text = (ROOT / ".github/workflows" / workflow).read_text()
    export_steps = [step for step in text.split("      - name:")
                    if "scripts/export_to_supabase.py" in step]
    assert len(export_steps) == count
    for step in export_steps:
        assert "SUPABASE_DB_URL_SESSION: ${{ secrets.SUPABASE_DB_URL_SESSION }}" in step
        assert "--fixture-core-only" in step or "--atomic-fixture-detail" in step


@pytest.fixture(scope="module")
def postgres(tmp_path_factory):
    initdb = shutil.which("initdb")
    pg_ctl = shutil.which("pg_ctl")
    if not initdb or not pg_ctl:
        pytest.skip("Local PostgreSQL binaries are required for disposable lifecycle replay")
    root = tmp_path_factory.mktemp("postponed-pg")
    data = root / "db"
    socket_dir = tempfile.TemporaryDirectory(prefix="jxd-pg-", dir="/tmp")
    sockets = Path(socket_dir.name)
    subprocess.run([initdb, "-D", str(data), "-A", "trust", "--no-locale"],
                   check=True, capture_output=True)
    if os.environ.get("JXD_TEST_POSTGRES_TCP") == "1":
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        options = f"-F -h 127.0.0.1 -p {port} -k ''"
        url = f"host=127.0.0.1 port={port} dbname=postgres user={getpass.getuser()} connect_timeout=5"
    else:
        options = f"-F -h '' -k {sockets}"
        url = f"host={sockets} dbname=postgres user={getpass.getuser()} connect_timeout=5"
    subprocess.run([pg_ctl, "-D", str(data), "-l", str(root / "postgres.log"),
                    "-o", options, "-w", "start"],
                   check=True, capture_output=True)
    try:
        with pytest.MonkeyPatch.context() as pg_env:
            # Keep every libpq connection in this module on the local socket.
            for name in tuple(os.environ):
                if name.startswith("PG") or name in {
                    "DATABASE_URL", "SUPABASE_DB_URL", "SUPABASE_DB_URL_SESSION",
                }:
                    pg_env.delenv(name)
            connect_owned_postgres(url, data).close()
            yield url, data
    finally:
        subprocess.run([pg_ctl, "-D", str(data), "-m", "immediate", "-w", "stop"],
                       check=True, capture_output=True)
        socket_dir.cleanup()


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    original = socket.socket.connect

    def connect(sock, address):
        if sock.family != socket.AF_UNIX:
            raise AssertionError("Network access prohibited during lifecycle replay")
        return original(sock, address)

    monkeypatch.setattr(socket.socket, "connect", connect)


def test_disposable_connection_ignores_poisoned_libpq_environment(postgres, monkeypatch):
    url, data = postgres
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    monkeypatch.setenv("PGPORT", "1")
    monkeypatch.setenv("PGSERVICE", "missing_disposable_test_service")
    monkeypatch.setenv("PGOPTIONS", "-c search_path=poisoned")
    monkeypatch.setenv("SUPABASE_DB_URL", "postgres://127.0.0.1:1/poisoned")
    connect_owned_postgres(url, data).close()
    assert os.environ["PGHOSTADDR"] == "127.0.0.1"
    assert os.environ["PGSERVICE"] == "missing_disposable_test_service"


def test_fixture_season_stubs_preserve_authoritative_metadata(postgres):
    url, data = postgres
    conn = connect_owned_postgres(url, data)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                create table public.seasons(
                    id bigint primary key, league_id bigint not null, name text,
                    start_date date, end_date date, is_current boolean
                )
            """)

        current = {
            "id": 28083, "league_id": 8, "name": "2026/2027",
            "start_date": "2026-08-21", "end_date": "2027-05-23",
            "is_current": True,
        }
        upsert_season_metadata(conn, [current])
        stub = {**current, "name": " ", "start_date": None, "end_date": "", "is_current": False}
        upsert_season_metadata(conn, [stub, {**stub, "id": 28084}])

        with conn.cursor() as cur:
            cur.execute("select id, name, start_date, end_date, is_current from public.seasons order by id")
            assert cur.fetchall() == [
                (28083, "2026/2027", date(2026, 8, 21), date(2027, 5, 23), True),
                (28084, None, None, None, False),
            ]

        correction = {**current, "name": "2026/27", "start_date": "2026-08-22",
                      "end_date": "2027-05-24", "is_current": False}
        upsert_season_metadata(conn, [correction])

        with conn.cursor() as cur:
            cur.execute("select name, start_date, end_date, is_current from public.seasons where id = 28083")
            assert cur.fetchone() == ("2026/27", date(2026, 8, 22), date(2027, 5, 24), False)
    finally:
        conn.close()


@pytest.fixture
def replay(postgres, tmp_path):
    url, data = postgres
    conn = connect_owned_postgres(url, data)
    with conn.cursor() as cur:
        cur.execute("drop schema public cascade; create schema public; drop schema if exists operations cascade; create schema operations")
        cur.execute("""
          create table operations.player_history_review(fixture_id bigint primary key, snapshot_id bigint,
            serving_key text, provider_key text, disposition text, reason text, possible_zeros int,
            first_seen timestamptz, checked_at timestamptz, original_key text, original_serving text,
            original_decision text, original_reason text);
          create function operations.player_history_key(bigint) returns text
            language sql as $$select 'test-revision'::text$$;
          create table operations.pipeline_job_runs(id uuid primary key default gen_random_uuid(),
            created_at timestamptz default now(), job_id text, job_name text, status text,
            started_at timestamptz, finished_at timestamptz, duration_ms integer, release_id text,
            evidence_summary text, evidence jsonb not null default '{}'::jsonb);
          -- Existing cross-repository dependency from statswebsite-web:
          -- 20261204101607_leaderboard_stat_window_freshness.sql. Retain the
          -- actual provider-period function used by the ordinary queue query.
          create schema if not exists leaderboard_shadow_v1;
          create or replace function leaderboard_shadow_v1.fixture_verified_finished_at_v1(
            p_payload jsonb,p_status text,p_start timestamptz,p_accepted timestamptz
          ) returns timestamptz language sql stable set search_path='' as $$
            select max(to_timestamp((period.value->>'ended')::double precision))
            from jsonb_array_elements(case when jsonb_typeof(p_payload->'periods')='array'
              then p_payload->'periods' else '[]'::jsonb end) period(value)
            where (period.value->>'ended') ~ '^[0-9]{10}$'
              and (period.value->>'type_id') ~ '^[0-9]+$'
              and case
                when upper(p_status) in ('FT_PEN','FT-PEN','FTP','AFTER_PENALTIES') then (period.value->>'type_id')::integer=5
                when upper(p_status)='AET' then (period.value->>'type_id')::integer in (3,4,39)
                else (period.value->>'type_id')::integer=2 end
              and to_timestamp((period.value->>'ended')::double precision)>=p_start
              and to_timestamp((period.value->>'ended')::double precision)<=p_accepted;
          $$;
          do $$ begin
            if not exists(select from pg_roles where rolname='service_role') then create role service_role; end if;
            if not exists(select from pg_roles where rolname='anon') then create role anon; end if;
            if not exists(select from pg_roles where rolname='authenticated') then create role authenticated; end if;
          end $$;
          create table teams(id bigint primary key);
          create table fixtures(id bigint primary key, home_team_id bigint, away_team_id bigint,
            league_id bigint, season_id bigint, starting_at timestamptz, status text, status_code text,
            home_score int, away_score int, home_ht_score int, away_ht_score int,
            detail_finish_evidence_at timestamptz);
          create table players(id bigint primary key, name text, display_name text, short_name text,
            common_name text, team_id bigint, team_updated_at timestamptz, image_path text);
          create table fixture_players(fixture_id bigint, player_id bigint, team_id bigint, is_starter bool,
            minutes_played int, position_name text, detailed_position_id bigint, detailed_position_name text,
            detailed_position_code text, formation_field text, lineup_detailed_position_id bigint,
            lineup_detailed_position_name text, lineup_detailed_position_code text, formation_position int,
            position_abbr text, provider_snapshot_id bigint, primary key(fixture_id,player_id));
          create table fixture_statistics(fixture_id bigint, team_id bigint, type_id bigint,
            value numeric, provider_snapshot_id bigint, primary key(fixture_id,team_id,type_id));
          create table fixture_player_statistics(fixture_id bigint, player_id bigint, team_id bigint,
            type_id bigint, value numeric, provider_snapshot_id bigint,
            primary key(fixture_id,player_id,type_id));
          create table fixture_detail_snapshots(id bigint generated always as identity primary key,
            fixture_id bigint, league_id bigint, season_id bigint, payload_hash text, normalized_hash text,
            provider_status text, quality_status text, payload jsonb, release_id text, error text,
            fetched_at timestamptz, last_seen_at timestamptz, accepted_at timestamptz,
            unique(fixture_id,payload_hash));
          create table fixture_stats_quality_exclusions(fixture_id bigint primary key references fixtures(id),
            league_id bigint, season_id bigint, exclusion_type text, reason text, source text, evidence jsonb,
            first_identified_at timestamptz default now(), last_checked_at timestamptz,
            updated_at timestamptz, next_review_at timestamptz);
          create table fixture_detail_delivery_status(fixture_id bigint primary key, status text,
            next_attempt_at timestamptz, updated_at timestamptz, last_attempted_at timestamptz,
            first_seen_at timestamptz, reason_code text, stable_fetch_count int default 0, last_error text,
            next_revalidation_at timestamptz, last_successful_at timestamptz, delivery_contract_version int,
            accepted_snapshot_id bigint, player_stat_parity bool, lineup_parity bool,
            target_player_stat_count int, target_lineup_count int);
          create table projection_replays(fixture_id bigint primary key, calls int);
          create function refresh_player_stats_for_fixture(fid bigint) returns int language plpgsql as $$
          begin
            insert into projection_replays values(fid,1) on conflict(fixture_id) do update set calls=projection_replays.calls+1;
            return 1;
          end $$;
          create table preserved_bets(id bigint primary key, fixture_id bigint, player_id bigint,
            status text, threshold numeric);
          insert into teams values(101),(202);
        """)
    conn.commit()
    for name, kind in (
        ("league_id", "bigint"), ("season_id", "bigint"), ("attempts", "int"),
        ("last_checked_at", "timestamptz"), ("provider_status", "text"), ("provider_finished", "bool"),
        ("provider_team_stat_count", "int"), ("provider_player_stat_count", "int"), ("provider_lineup_count", "int"),
        ("provider_team_stat_types", "jsonb"), ("provider_missing_type_ids", "jsonb"),
        ("provider_player_stat_types", "jsonb"), ("provider_missing_player_type_ids", "jsonb"),
        ("source_snapshot", "jsonb"), ("target_snapshot", "jsonb"), ("release_id", "text"),
        ("last_payload_hash", "text"), ("last_normalized_hash", "text"),
        ("target_team_stat_count", "int"), ("parity_checked_at", "timestamptz"),
    ):
        with conn.cursor() as cur:
            cur.execute(f"alter table fixture_detail_delivery_status add column {name} {kind}")
    conn.commit()
    with conn.cursor() as cur:
        cur.execute((ROOT / "supabase/migrations/20260831191000_fixture_detail_atomic_publish_v2.sql").read_text())
    conn.commit()
    engine = create_engine(f"sqlite:///{tmp_path / 'spool.sqlite'}")
    Base.metadata.create_all(engine)
    client = Mock()
    client.fetch_collection.side_effect = AssertionError("Unconfigured provider mock")
    try:
        yield Replay(conn, url, engine, client)
    finally:
        conn.close()
        engine.dispose()


def payload(status="FT", *, fixture_id=FIXTURE, shots=2, complete=True):
    return {
        "id": fixture_id, "league_id": 8, "season_id": 10,
        "starting_at": "2026-10-09 12:00:00", "state": {"short_name": status},
        "participants": [{"id": 101, "name": "Home", "meta": {"location": "home"}},
                         {"id": 202, "name": "Away", "meta": {"location": "away"}}],
        "scores": [{"description": "CURRENT", "type_id": 1525, "participant_id": 101, "score": {"participant": "home", "goals": 1}},
                   {"description": "CURRENT", "type_id": 1525, "participant_id": 202, "score": {"participant": "away", "goals": 0}}],
        "statistics": [{"participant_id": team, "type_id": stat, "data": {"value": 1}}
                       for team in (101, 202) for stat in delivery.TRACKED_TEAM_STAT_TYPES],
        "lineups": [{"team_id": team, "player_id": player, "type_id": 11,
                     "player": {"id": player, "name": f"Player {player}"},
                     "details": [{"type_id": 119, "data": {"value": 90}},
                                 {"type_id": 42, "data": {"value": shots if player == 11 else 0}},
                                 {"type_id": 86, "data": {"value": 1 if player == 11 else 0}}]}
                    for team, players in ((101, range(11, 22)), (202, range(22, 33)))
                    for player in players] if complete else [],
    }


class Replay:
    def __init__(self, conn, url, engine, client):
        self.conn, self.url, self.engine, self.client = conn, url, engine, client

    def sql(self, query, params=()):
        with self.conn.cursor() as cur:
            cur.execute(query, params)
            result = cur.fetchall() if cur.description else []
        self.conn.commit()
        return result

    def discover(self, data):
        self.client.fetch_collection.side_effect = None
        self.client.fetch_collection.return_value = [copy.deepcopy(data)]
        with Session(self.engine) as session:
            assert SyncService(self.client, session).sync_fixtures_between(
                date(2026, 10, 9), date(2026, 10, 9), [8], ["participants", "scores", "state"]) == 1
            fixture = session.get(Fixture, data["id"])
            columns = ("id", "home_team_id", "away_team_id", "league_id", "season_id",
                       "starting_at", "status", "status_code", "home_score", "away_score")
            upsert_fixture_core(self.conn, [{key: getattr(fixture, key) for key in columns}])

    def quarantine(self, fixture_id=FIXTURE):
        self.sql("""insert into fixture_stats_quality_exclusions
          (fixture_id,exclusion_type,evidence,last_checked_at,next_review_at)
          values(%s,'provider_unavailable','{"provider_status":"POST"}',now()-interval '2 days',now()+interval '7 days')
          on conflict(fixture_id) do update set last_checked_at=excluded.last_checked_at,
            next_review_at=excluded.next_review_at""", (fixture_id,))
        self.sql("""insert into fixture_detail_delivery_status
          (fixture_id,status,next_attempt_at,updated_at,first_seen_at)
          values(%s,'excluded',now()+interval '7 days',now(),now())""", (fixture_id,))

    def publish(self, data):
        assessment = delivery.assess_provider_payload(data)
        snapshot_id = delivery.persist_provider_snapshot(self.url, data["id"], 8, 10, data, assessment,
                    delivery.provider_payload_hash(data), delivery.normalized_provider_hash(data))
        if assessment.status != "ready":
            return False
        delivery.store_provider_detail(self.engine, self.client, data["id"], data, assessment)
        self.export(data, snapshot_id)
        delivery.activate_provider_snapshot(self.url, data["id"], snapshot_id)
        with self.engine.connect() as source:
            raw = source.connection.driver_connection
            assert not delivery.compare_snapshots(delivery.source_snapshot(raw, data["id"]),
                                                  delivery.target_snapshot(self.conn, data["id"]))
        return True

    def export(self, data, snapshot_id):
        with Session(self.engine) as session:
            def rows(model):
                return [{column.name: getattr(row, column.name) for column in model.__table__.columns}
                        for row in session.query(model).filter(model.fixture_id == data["id"]).all()]
            atomic_fixture_detail_publish(self.conn, fixture_id=data["id"], snapshot_id=snapshot_id,
                fixture_players=rows(FixturePlayer), fixture_statistics=rows(FixtureStatistic),
                fixture_player_statistics=rows(FixturePlayerStatistic),
                player_dimensions=[{"id": row["player_id"], "name": f"Player {row['player_id']}"} for row in data["lineups"]])

    def shots(self, fixture_id=FIXTURE, player=11):
        return self.sql("select value from fixture_player_statistics where fixture_id=%s and player_id=%s and type_id=42", (fixture_id, player))


def test_normal_fixture_to_played_complete(replay):
    replay.discover(payload("NS"))
    assert not is_hidden({"status": "NS"})
    replay.discover(payload())
    assert replay.publish(payload())
    assert replay.shots() == [(2,)]
    assert replay.shots(player=22) == [(0,)]  # Only an explicit provider zero.


@pytest.mark.parametrize("source_table", (
    "fixture_players", "fixture_statistics", "fixture_player_statistics",
))
def test_atomic_importer_waits_for_source_publication_fence_then_commits(replay, postgres, source_table):
    """The real fixture-detail RPC must finish after the leaderboard's source lock."""
    data = payload()
    replay.discover(data)
    assessment = delivery.assess_provider_payload(data)
    snapshot_id = delivery.persist_provider_snapshot(
        replay.url, data["id"], 8, 10, data, assessment,
        delivery.provider_payload_hash(data), delivery.normalized_provider_hash(data),
    )
    assert assessment.status == "ready"
    delivery.store_provider_detail(replay.engine, replay.client, data["id"], data, assessment)

    url, data_dir = postgres
    publisher = connect_owned_postgres(url, data_dir)
    observer = connect_owned_postgres(url, data_dir)
    importer_pid = replay.sql("select pg_backend_pid()")[0][0]
    outcome = {}

    def run_importer():
        try:
            replay.export(data, snapshot_id)
        except BaseException as exc:
            outcome["error"] = exc

    thread = threading.Thread(target=run_importer, daemon=True)
    try:
        with publisher.cursor() as cur:
            cur.execute(f"lock table public.{source_table} in share mode nowait")
        thread.start()
        deadline = time.monotonic() + 5
        waiting = False
        while time.monotonic() < deadline:
            with observer.cursor() as cur:
                cur.execute(
                    "select wait_event_type from pg_stat_activity where pid = %s",
                    (importer_pid,),
                )
                waiting = cur.fetchone() == ("Lock",)
            observer.commit()
            if waiting or "error" in outcome:
                break
            time.sleep(0.05)
        assert waiting, f"Importer did not wait on source publication lock: {outcome}"
        with observer.cursor() as cur:
            cur.execute(
                f"select count(*) from public.{source_table} where fixture_id = %s",
                (FIXTURE,),
            )
            assert cur.fetchone() == (0,)
        observer.commit()
    finally:
        publisher.commit()
        thread.join(timeout=10)
        publisher.close()
        observer.close()

    assert not thread.is_alive(), "Importer did not finish after publication released its lock"
    assert not outcome, f"Importer failed after publication released its lock: {outcome}"
    assert replay.shots() == [(2,)]
    with replay.engine.connect() as source:
        raw = source.connection.driver_connection
        assert not delivery.compare_snapshots(
            delivery.source_snapshot(raw, FIXTURE),
            delivery.target_snapshot(replay.conn, FIXTURE),
        )


@pytest.mark.parametrize("source_table", (
    "fixture_players", "fixture_statistics", "fixture_player_statistics",
))
def test_source_publication_lock_refuses_active_atomic_importer(replay, postgres, source_table):
    """An in-flight importer must block the publisher's fail-fast source fence."""
    data = payload()
    replay.discover(data)
    assessment = delivery.assess_provider_payload(data)
    snapshot_id = delivery.persist_provider_snapshot(
        replay.url, data["id"], 8, 10, data, assessment,
        delivery.provider_payload_hash(data), delivery.normalized_provider_hash(data),
    )
    assert assessment.status == "ready"
    delivery.store_provider_detail(replay.engine, replay.client, data["id"], data, assessment)
    replay.sql(f"""
        create function public.wait_for_importer_probe() returns trigger
        language plpgsql as $$
        begin
            perform pg_advisory_lock(741911);
            perform pg_advisory_unlock(741911);
            return new;
        end $$;
        create trigger wait_for_importer_probe before insert
        on public.{source_table} for each row
        execute function public.wait_for_importer_probe()
    """)

    url, data_dir = postgres
    publisher = connect_owned_postgres(url, data_dir)
    observer = connect_owned_postgres(url, data_dir)
    importer_pid = replay.sql("select pg_backend_pid()")[0][0]
    outcome = {}

    def run_importer():
        try:
            replay.export(data, snapshot_id)
        except BaseException as exc:
            outcome["error"] = exc

    thread = threading.Thread(target=run_importer, daemon=True)
    try:
        with publisher.cursor() as cur:
            cur.execute("select pg_advisory_lock(741911)")
        publisher.commit()
        thread.start()
        deadline = time.monotonic() + 5
        active = False
        while time.monotonic() < deadline:
            with observer.cursor() as cur:
                cur.execute("""
                    select exists (
                        select 1 from pg_locks
                        where pid = %s and granted and mode = 'RowExclusiveLock'
                          and relation = %s::regclass
                    ), wait_event_type
                    from pg_stat_activity where pid = %s
                """, (importer_pid, f"public.{source_table}", importer_pid))
                held_lock, wait_type = cur.fetchone()
                active = held_lock and wait_type == "Lock"
            observer.commit()
            if active or "error" in outcome:
                break
            time.sleep(0.05)
        assert active, f"Atomic importer did not hold the source write lock: {outcome}"
        with pytest.raises(psycopg2.errors.LockNotAvailable):
            with publisher.cursor() as cur:
                cur.execute(f"lock table public.{source_table} in share mode nowait")
        publisher.rollback()
        with observer.cursor() as cur:
            cur.execute(
                f"select count(*) from public.{source_table} where fixture_id = %s",
                (FIXTURE,),
            )
            assert cur.fetchone() == (0,)
        observer.commit()
    finally:
        with publisher.cursor() as cur:
            cur.execute("select pg_advisory_unlock(741911)")
        publisher.commit()
        thread.join(timeout=10)
        publisher.close()
        observer.close()

    assert not thread.is_alive(), "Atomic importer did not finish after the probe released"
    assert not outcome, f"Atomic importer failed after the probe released: {outcome}"
    assert replay.shots() == [(2,)]
    with replay.engine.connect() as source:
        raw = source.connection.driver_connection
        assert not delivery.compare_snapshots(
            delivery.source_snapshot(raw, FIXTURE),
            delivery.target_snapshot(replay.conn, FIXTURE),
        )


def test_batched_export_keeps_per_fixture_snapshot_lineage_in_disposable_postgres(
    replay, tmp_path, monkeypatch,
):
    from scripts import export_to_supabase as exporter

    fixtures = [payload(fixture_id=FIXTURE), payload(fixture_id=FIXTURE + 1)]
    snapshots = {}
    for data in fixtures:
        replay.discover(data)
        assessment = delivery.assess_provider_payload(data)
        snapshots[data["id"]] = delivery.persist_provider_snapshot(
            replay.url, data["id"], 8, 10, data, assessment,
            delivery.provider_payload_hash(data), delivery.normalized_provider_hash(data),
        )
        delivery.store_provider_detail(replay.engine, replay.client, data["id"], data, assessment)

    mapping = tmp_path / "snapshots.json"
    mapping.write_text(json.dumps({str(key): value for key, value in snapshots.items()}))
    report = tmp_path / "batch-report.json"
    monkeypatch.setattr(sys, "argv", [
        "export_to_supabase.py", "--strict", "--leagues", "8",
        "--fixture-ids", f"{FIXTURE},{FIXTURE + 1}", "--keep-all-seasons",
        "--protect-empty-detail", "--require-detail", "--atomic-fixture-detail",
        "--skip-odds-snapshots", "--skip-odds-outcomes", "--skip-prune",
        "--provider-snapshot-ids-json", str(mapping), "--report-json", str(report),
    ])
    monkeypatch.setattr(exporter, "DB_PATH", str(replay.engine.url.database))
    monkeypatch.setattr(exporter, "SUPABASE_DB_URL", replay.url)
    monkeypatch.setattr(exporter, "require_env", lambda *_: None)
    monkeypatch.setattr(exporter, "choose_keep_seasons", lambda *_args, **_kwargs: {10})
    monkeypatch.setattr(exporter, "fetch_seasons", lambda *_: [])
    monkeypatch.setattr(exporter, "fetch_rounds", lambda *_: [])
    monkeypatch.setattr(exporter, "fetch_sidelined_players", lambda *_: [])
    monkeypatch.setattr(exporter, "fetch_player_team_history", lambda *_: [])
    monkeypatch.setattr(exporter, "filter_rows_for_remote_schema", lambda _table, rows: rows)
    parent_calls = []

    def publish_parents(table, rows, *_args):
        parent_calls.append((table, len(rows)))
        return len(rows), 0

    monkeypatch.setattr(exporter, "upsert_table", publish_parents)
    exporter.main()

    result = json.loads(report.read_text())
    assert result["atomic_published_fixture_ids"] == [FIXTURE, FIXTURE + 1]
    assert result["atomic_failed_fixtures"] == []
    assert parent_calls.count(("fixtures", 2)) == 1
    for data in fixtures:
        with replay.engine.connect() as source:
            raw = source.connection.driver_connection
            assert not delivery.compare_snapshots(
                delivery.source_snapshot(raw, data["id"]),
                delivery.target_snapshot(replay.conn, data["id"]),
            )
        assert replay.sql(
            "select distinct provider_snapshot_id from fixture_player_statistics where fixture_id=%s",
            (data["id"],),
        ) == [(snapshots[data["id"]],)]

    # The same bounded exporter must retain each fixture's atomic lineage on
    # later confirmed detail revisions, including different player values.
    retry_snapshots = {}
    for data in (payload(fixture_id=FIXTURE, shots=4),
                 payload(fixture_id=FIXTURE + 1, shots=5)):
        assessment = delivery.assess_provider_payload(data)
        retry_snapshots[data["id"]] = delivery.persist_provider_snapshot(
            replay.url, data["id"], 8, 10, data, assessment,
            delivery.provider_payload_hash(data), delivery.normalized_provider_hash(data),
        )
        delivery.store_provider_detail(replay.engine, replay.client, data["id"], data, assessment)
    mapping.write_text(json.dumps({str(key): value for key, value in retry_snapshots.items()}))
    exporter.main()
    retry_report = json.loads(report.read_text())
    assert retry_report["atomic_published_fixture_ids"] == [FIXTURE, FIXTURE + 1]
    assert retry_report["atomic_failed_fixtures"] == []
    for fixture_id, shots in ((FIXTURE, 4), (FIXTURE + 1, 5)):
        with replay.engine.connect() as source:
            raw = source.connection.driver_connection
            assert not delivery.compare_snapshots(
                delivery.source_snapshot(raw, fixture_id),
                delivery.target_snapshot(replay.conn, fixture_id),
            )
        assert replay.shots(fixture_id) == [(shots,)]
        assert replay.sql(
            "select distinct provider_snapshot_id from fixture_player_statistics where fixture_id=%s",
            (fixture_id,),
        ) == [(retry_snapshots[fixture_id],)]


def test_discovery_alone_quarantines_postponement_until_complete_recovery(replay):
    replay.discover(payload())
    assert replay.publish(payload())
    replay.discover(payload("POST"))
    assert replay.sql("select evidence->>'provider_status' from fixture_stats_quality_exclusions") == [("POST",)]
    rescheduled = payload("NS")
    rescheduled["starting_at"] = "2026-10-10 12:00:00"
    replay.discover(rescheduled)
    replay.discover(payload())
    assert replay.sql("select home_score,away_score from fixtures") == [(None, None)]
    assert not replay.publish(payload(complete=False))
    assert replay.sql("select home_score,away_score from fixtures") == [(None, None)]
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == [FIXTURE]
    assert replay.publish(payload(shots=3))
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]
    assert replay.sql("select home_score,away_score from fixtures") == [(1, 0)]
    assert replay.shots() == [(3,)]


def test_discovery_quarantine_is_idempotent_and_preserves_accepted_evidence(replay):
    replay.discover(payload())
    assert replay.publish(payload())
    previous = replay.sql("select quality_status,payload,release_id,accepted_at from fixture_detail_snapshots")
    replay.discover(payload("POST"))
    first = replay.sql("select first_identified_at from fixture_stats_quality_exclusions")
    replay.discover(payload("POST"))
    assert replay.sql("select first_identified_at from fixture_stats_quality_exclusions") == first
    assert replay.sql("select quality_status,payload,release_id,accepted_at from fixture_detail_snapshots") == previous


@pytest.mark.parametrize("kind,status", [("duplicate", "POST"), ("provider_unavailable", "CANC")])
def test_discovery_preserves_unrelated_quarantine(replay, kind, status):
    replay.discover(payload("NS"))
    replay.sql("""insert into fixture_stats_quality_exclusions(fixture_id,exclusion_type,evidence)
        values(%s,%s,jsonb_build_object('provider_status',%s::text))""", (FIXTURE, kind, status))
    before = replay.sql("select * from fixture_stats_quality_exclusions")
    replay.discover(payload("POST"))
    assert replay.sql("select * from fixture_stats_quality_exclusions") == before


def test_reviewed_abandoned_league_result_recovers_only_with_matching_provider_detail(replay):
    # The KNVB awarded Cambuur's stopped match 4-0; the provider later changed
    # its original ABANDONED status to FT with lineups and match statistics.
    data = payload(fixture_id=19714606)
    data.update(league_id=72, season_id=27958, starting_at="2026-10-31 20:00:00")
    for participant in data["participants"]:
        participant["id"] = {101: 1435, 202: 664}[participant["id"]]
    for collection in ("scores", "statistics"):
        for row in data[collection]:
            row["participant_id"] = {101: 1435, 202: 664}[row["participant_id"]]
    for row in data["lineups"]:
        row["team_id"] = {101: 1435, 202: 664}[row["team_id"]]
    data["scores"][0]["score"]["goals"] = 4
    replay.sql("insert into teams(id) values(1435),(664)")
    replay.discover(data)
    replay.quarantine(data["id"])
    replay.sql("""update fixture_stats_quality_exclusions
        set source='stats_integrity_audit', evidence='{"provider_status":"ABANDONED"}'::jsonb
        where fixture_id=%s""", (data["id"],))
    wrong_score = copy.deepcopy(data)
    wrong_score["scores"][0]["score"]["goals"] = 3
    with pytest.raises(ValueError, match="differs from the KNVB final result"):
        replay.publish(wrong_score)
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions where fixture_id=%s", (data["id"],)) == [(1,)]
    assert replay.shots(fixture_id=data["id"]) == []
    assert replay.publish(data)
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions where fixture_id=%s", (data["id"],)) == [(0,)]
    assert replay.sql("select status,home_score,away_score from fixtures where id=%s", (data["id"],)) == [("FT", 4, 0)]
    assert replay.shots(fixture_id=data["id"]) == [(2,)]


@pytest.mark.parametrize("case", ["replayed", "unchanged kickoff", "unproved finish", "different opponent"])
def test_audited_abandoned_fixture_requires_a_verified_replay(replay, case):
    old_kickoff = datetime(2026, 10, 9, 12, tzinfo=timezone.utc)
    kickoff = datetime(2026, 10, 10, 12, tzinfo=timezone.utc)
    original = payload("ABANDONED")
    original["starting_at_timestamp"] = int((kickoff if case == "unchanged kickoff" else old_kickoff).timestamp())
    if case == "different opponent":
        original["participants"][1]["id"] = 303
    finished = payload()
    finished["starting_at"] = "2026-10-10 12:00:00"
    finished["starting_at_timestamp"] = int(kickoff.timestamp())
    if case != "unproved finish":
        finished["periods"] = [{"type_id": 2, "ended": int(kickoff.timestamp()) + 6240}]
    replay.discover(finished)
    replay.sql("update fixtures set starting_at=%s where id=%s", (kickoff, FIXTURE))
    replay.quarantine()
    replay.sql("""
      update fixture_stats_quality_exclusions
      set source='stats_integrity_audit', evidence='{"provider_status":"ABANDONED"}'::jsonb
      where fixture_id=%s
    """, (FIXTURE,))
    snapshot_id = delivery.persist_provider_snapshot(
        replay.url, FIXTURE, 8, 10, original, delivery.assess_provider_payload(original),
        delivery.provider_payload_hash(original), delivery.normalized_provider_hash(original),
    )
    replay.sql("""
      update fixture_detail_snapshots
      set fetched_at='2026-10-09 14:01+00', last_seen_at='2026-10-09 14:01+00'
      where id=%s
    """, (snapshot_id,))
    if case == "replayed":
        assert replay.publish(finished)
        assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]
        assert replay.shots() == [(2,)]
    else:
        with pytest.raises(ValueError, match="verified rescheduled match|identities differ"):
            replay.publish(finished)
        assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]
        assert replay.shots() == []


def test_reviewed_abandoned_guard_rejects_other_results_and_quarantines():
    from scripts.export_to_supabase import reviewed_abandoned_result

    fixture = (1435, 664, 72, 27958, "FT", 4, 0)
    exclusion = ("provider_unavailable", {"provider_status": "ABANDONED"}, None, None,
                 "stats_integrity_audit")
    assert reviewed_abandoned_result(19714606, fixture, exclusion)
    assert not reviewed_abandoned_result(19714607, fixture, exclusion)
    assert not reviewed_abandoned_result(19714606, fixture[:-1] + (1,), exclusion)
    assert not reviewed_abandoned_result(19714606, fixture, exclusion[:-1] + ("other",))
    assert not reviewed_abandoned_result(19714606, fixture, exclusion[:1] +
                                         ({"provider_status": "CANC"},) + exclusion[2:])


def test_discovery_quarantine_failure_rolls_back_core_update(replay):
    replay.discover(payload())
    replay.sql("""create function reject_quarantine() returns trigger language plpgsql as $$
        begin raise exception 'simulated quarantine persistence failure'; end $$;
        create trigger reject_quarantine before insert on fixture_stats_quality_exclusions
        for each row execute function reject_quarantine()""")
    with pytest.raises(psycopg2.Error, match="simulated quarantine persistence failure"):
        replay.discover(payload("POST"))
    assert replay.sql("select status,home_score,away_score from fixtures") == [("FT", 1, 0)]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]


def test_rolling_history_defers_quarantine_without_publishing_or_releasing(replay):
    replay.discover(payload("POST"))
    replay.discover(payload())
    before = replay.sql("select * from fixture_stats_quality_exclusions")
    result = atomic_fixture_detail_publish(replay.conn, fixture_id=FIXTURE, snapshot_id=None,
        fixture_players=[], fixture_statistics=[], fixture_player_statistics=[], defer_quarantined=True)
    assert result["deferred"] == "quarantine_requires_validated_snapshot"
    assert replay.sql("select * from fixture_stats_quality_exclusions") == before
    assert replay.sql("select home_score,away_score from fixtures") == [(None, None)]
    assert replay.shots() == []
    normal = payload(fixture_id=FIXTURE + 1)
    replay.discover(normal)
    assert replay.publish(normal)
    assert replay.shots(FIXTURE + 1) == [(2,)]


def test_nonatomic_detail_command_rejected_before_any_connection(monkeypatch):
    from scripts import export_to_supabase as exporter

    monkeypatch.setattr(sys, "argv", ["export_to_supabase.py", "--strict"])
    monkeypatch.setattr(exporter, "get_conn", Mock(side_effect=AssertionError("Unexpected source connection")))
    with pytest.raises(SystemExit, match="requires --atomic-fixture-detail"):
        exporter.main()


def test_legacy_sync_wrapper_uses_the_guarded_atomic_export():
    text = (ROOT / "scripts/vps/run_sync.sh").read_text()
    command = text.split("if ! python scripts/export_to_supabase.py", 1)[1].split("; then", 1)[0]
    assert "--atomic-fixture-detail" in command


def test_scheduled_refresh_only_discovers_yesterdays_final_fixture(replay, monkeypatch):
    from datetime import timedelta
    from scripts import sync_odds

    today = datetime.utcnow().date()
    yesterday = today - timedelta(days=1)
    data = payload()
    data["starting_at"] = f"{yesterday} 19:30:00"
    replay.client.fetch_collection.side_effect = None
    replay.client.fetch_collection.return_value = [data]
    monkeypatch.setenv("SPORTMONKS_API_TOKEN", "offline-test-token")
    monkeypatch.setattr(sync_odds, "get_engine", lambda: replay.engine)
    monkeypatch.setattr(sync_odds, "SportMonksClient", lambda: replay.client)
    monkeypatch.setattr(sys, "argv", ["sync_odds.py", "--refresh-only", "--refresh-upcoming",
        "--days-back", "2", "--days-forward", "31", "--leagues", "8",
        "--no-refresh-squads-missing", "--no-refresh-sidelined-window"])
    sync_odds.main()
    path = replay.client.fetch_collection.call_args.args[0]
    assert f"/{today - timedelta(days=2)}/" in path
    assert str(today + timedelta(days=31)) in path
    with Session(replay.engine) as session:
        assert session.get(Fixture, FIXTURE).status == "FT"


def test_postponed_rescheduled_same_identity_preserves_bets(replay):
    replay.discover(payload("POST"))
    replay.quarantine()
    replay.sql("insert into preserved_bets values(1,%s,11,'pending',1)", (FIXTURE,))
    assert is_hidden({"status": "POST"})
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == []
    rescheduled = payload("NS")
    rescheduled["starting_at"] = "2026-10-10 12:00:00"
    replay.discover(rescheduled)
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == []
    replay.discover(payload())
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == [FIXTURE]
    assert delivery.excluded_target_fixture_ids(replay.url, [FIXTURE]) == set()
    assert replay.publish(payload())
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]
    assert replay.sql("select fixture_id,status from preserved_bets") == [(FIXTURE, "pending")]
    assert replay.sql("select count(*) from fixtures") == [(1,)]


def test_replacement_id_is_independent_never_transfers_bets(replay):
    replay.discover(payload("POST"))
    replay.quarantine()
    replay.sql("insert into preserved_bets values(1,%s,11,'pending',1)", (FIXTURE,))
    replacement = payload(fixture_id=FIXTURE + 1)
    replay.discover(replacement)
    assert replay.publish(replacement)
    assert replay.shots() == []
    assert replay.shots(FIXTURE + 1) == [(2,)]
    assert replay.sql("select fixture_id,status from preserved_bets") == [(FIXTURE, "pending")]
    assert replay.sql("select fixture_id from fixture_stats_quality_exclusions") == [(FIXTURE,)]
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == [FIXTURE + 1]


def test_old_postponement_quarantine_incomplete_then_complete(replay):
    replay.discover(payload())
    replay.quarantine()
    assert not replay.publish(payload(complete=False))
    assert replay.shots() == []
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]
    assert replay.publish(payload())
    assert replay.shots() == [(2,)]
    assert replay.sql("select quality_status from fixture_detail_snapshots order by id") == [("provider_pending",), ("accepted",)]


@pytest.mark.parametrize("short_window", [False, True])
def test_recent_rediscovered_postponement_gets_ordinary_detail_without_releasing_gate(replay, short_window):
    replay.discover(payload("POST"))
    replay.quarantine()
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 2, short_window_due_only=short_window) == []
    replay.discover(payload())
    replay.sql("update fixtures set starting_at=now()-interval '2 hours' where id=%s", (FIXTURE,))
    assert replay.sql("select home_score,away_score from fixtures") == [(None, None)]
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 2, short_window_due_only=short_window) == [FIXTURE]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]
    replay.sql("update fixture_stats_quality_exclusions set exclusion_type='duplicate'")
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 2, short_window_due_only=short_window) == []


def test_revisions_duplicates_and_accepted_snapshot_preservation(replay):
    replay.discover(payload())
    assert replay.publish(payload())
    assert replay.publish(payload())
    assert replay.sql("select count(*) from fixture_detail_snapshots") == [(1,)]
    assert replay.sql("select quality_status from fixture_detail_snapshots") == [("accepted",)]
    assert replay.publish(payload(shots=3))
    assert replay.shots() == [(3,)]
    assert replay.sql("select count(*) from fixture_detail_snapshots where quality_status='accepted'") == [(2,)]
    assert replay.sql("select count(*) from fixture_players") == [(22,)]


def test_missing_player_shots_never_becomes_zero(replay):
    data = payload()
    data["lineups"][0]["details"] = data["lineups"][0]["details"][:1]
    replay.discover(data)
    assert replay.publish(data)
    assert replay.shots() == []
    assert replay.shots(player=22) == [(0,)]


@pytest.mark.parametrize("failure", ["projection", "activation", "replacement"])
def test_recovery_failure_rolls_back_facts_quarantine_and_acceptance(replay, failure):
    replay.discover(payload())
    assert replay.publish(payload(shots=1))
    replay.quarantine()
    if failure == "projection":
        replay.sql("""create or replace function refresh_player_stats_for_fixture(fid bigint) returns int language plpgsql as $$
                      begin raise exception 'injected projection failure'; end $$""")
    else:
        table = "fixture_detail_snapshots" if failure == "activation" else "fixture_player_statistics"
        event = "update" if failure == "activation" else "insert"
        replay.sql(f"""create function fail_recovery() returns trigger language plpgsql as $$
                      begin raise exception 'injected {failure} failure'; end $$;
                      create trigger fail_recovery before {event} on {table} for each row execute function fail_recovery()""")
    with pytest.raises(psycopg2.Error, match=f"injected {failure} failure"):
        replay.publish(payload(shots=3))
    assert replay.shots() == [(1,)]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]
    assert replay.sql("select count(*) from fixture_detail_snapshots where quality_status='accepted'") == [(1,)]
    if failure == "projection":
        replay.sql("""create or replace function refresh_player_stats_for_fixture(fid bigint) returns int language sql as $$ select 1 $$""")
    else:
        replay.sql(f"drop trigger fail_recovery on {table}")
    assert replay.publish(payload(shots=3))
    assert replay.shots() == [(3,)]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]


@pytest.mark.parametrize("invalid", ["contradiction", "changed_quarantine", "stale", "sparse", "identity"])
def test_invalid_recovery_cannot_replace_or_unquarantine(replay, invalid):
    replay.discover(payload())
    assert replay.publish(payload(shots=1))
    replay.quarantine()
    data = payload(shots=3)
    if invalid == "contradiction":
        data["status"] = "POST"
    elif invalid == "changed_quarantine":
        replay.sql("update fixture_stats_quality_exclusions set exclusion_type='duplicate'")
    elif invalid == "stale":
        replay.sql("update fixture_stats_quality_exclusions set last_checked_at=now()+interval '1 hour'")
    elif invalid == "identity":
        data["participants"][0]["id"] = 999
    elif invalid == "sparse":
        data["statistics"] = data["statistics"][:1]
    if invalid in {"sparse", "identity"}:
        assert not replay.publish(data)
    else:
        with pytest.raises((ValueError, delivery.ProviderDetailIncompleteError)):
            replay.publish(data)
    assert replay.shots() == [(1,)]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]


def test_local_queue_rediscovery_and_retry_spacing(replay):
    replay.discover(payload())
    with replay.engine.connect() as connection:
        conn = connection.connection.driver_connection
        delivery.ensure_ledger(conn)
        conn.execute("""insert into fixture_detail_deliveries(fixture_id,status,provider_status,first_seen_at,
                      updated_at,next_attempt_at) values(?,'excluded','POST',datetime('now'),datetime('now'),datetime('now','+7 days'))""", (FIXTURE,))
        conn.commit()
        assert delivery.candidate_fixture_ids(conn, [8], 72, 10) == [FIXTURE]
        conn.execute("update fixture_detail_deliveries set status='provider_pending',stable_fetch_count=0")
        conn.commit()
        assert delivery.candidate_fixture_ids(conn, [8], 72, 10) == []


@pytest.mark.parametrize("sparse", [False, True])
def test_real_queue_command_completes_recovery_and_records_eligibility(replay, monkeypatch, tmp_path, sparse):
    from scripts import reconcile_stats_provider_queue as queue

    replay.discover(payload())
    replay.quarantine()
    data = payload()
    if sparse:
        data["statistics"] = [row for row in data["statistics"] if row["type_id"] not in {83, 85}]
        with sqlite3.connect(replay.engine.url.database) as conn:
            delivery.ensure_ledger(conn)
            conn.execute("""insert into fixture_detail_deliveries(fixture_id,status,provider_status,
                          first_seen_at,updated_at,last_normalized_hash,stable_fetch_count)
                          values(?,'excluded','POST',datetime('now'),datetime('now'),?,3)""",
                         (FIXTURE, delivery.normalized_provider_hash(data)))
    # Only provider transport and the exporter subprocess boundary are replaced;
    # the queue's SQL, ledger, assessment, staging, export and parity are real.
    monkeypatch.setenv("JXD_DB_PATH", str(replay.engine.url.database))
    monkeypatch.setattr(delivery, "SOURCE_DB", str(replay.engine.url.database))
    monkeypatch.setenv("SUPABASE_DB_URL_SESSION", replay.url)
    monkeypatch.setattr(queue, "SportMonksClient", lambda: replay.client)
    monkeypatch.setattr(queue, "acquire_process_lock", lambda: 0)
    monkeypatch.setattr(queue, "fetch_provider_fixtures", lambda *args: ({FIXTURE: data}, {}, 1))
    ensure_schema_calls = 0
    original_ensure_schema = queue.SyncService.ensure_schema

    def count_ensure_schema(self):
        nonlocal ensure_schema_calls
        ensure_schema_calls += 1
        return original_ensure_schema(self)

    monkeypatch.setattr(queue.SyncService, "ensure_schema", count_ensure_schema)

    def export_batch(ids, leagues, report_path, snapshot_ids=None, *, allow_batch=True, attempt_by_id=None):
        assert ids == [FIXTURE]
        replay.export(data, snapshot_ids[FIXTURE])
        return queue.ExportBatchResult((queue.ExportCommandResult.success(ids),))

    monkeypatch.setattr(queue, "export_batch", export_batch)
    replay.sql("""create function refresh_player_stats_season_eligible(league int, season int,
                 player bigint, fixtures bigint[]) returns int language sql as $$ select 1 $$""")
    monkeypatch.setattr(sys, "argv", ["reconcile_stats_provider_queue", "--leagues", "8",
                        "--batch-size", "1", "--max-batches", "1", "--report-json", str(tmp_path / "queue.json")])
    assert queue.main() == 0
    report = json.loads((tmp_path / "queue.json").read_text())
    assert report["stage_seconds"]["source_context"] >= 0
    if not sparse:
        assert ensure_schema_calls == 1
        assert report["stage_seconds"]["source_schema"] >= 0
        assert report["stage_seconds"]["source_store"] >= 0
    if sparse:
        assert ensure_schema_calls == 0
        assert "source_schema" not in report["stage_seconds"]
        assert replay.shots() == []
        assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]
        assert replay.sql("select status,stable_fetch_count from fixture_detail_delivery_status") == [("provider_pending", 1)]
        # Advance the confirmation schedule using isolated test state only.
        with sqlite3.connect(replay.engine.url.database) as conn:
            conn.execute("update fixture_detail_deliveries set next_attempt_at=datetime('now','-1 minute'),last_attempted_at=datetime('now','-16 minutes')")
        replay.sql("update fixture_detail_delivery_status set next_attempt_at=now()-interval '1 minute',last_attempted_at=now()-interval '16 minutes'")
        assert queue.main() == 0
        assert ensure_schema_calls == 1
        report = json.loads((tmp_path / "queue.json").read_text())
        assert report["stage_seconds"]["source_schema"] >= 0
        assert report["stage_seconds"]["source_store"] >= 0
    assert replay.sql("select status,player_stat_parity,lineup_parity from fixture_detail_delivery_status") == [("provider_sparse" if sparse else "verified", True, True)]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]
    assert replay.shots() == [(2,)]


def test_postponed_discovery_does_not_replace_existing_staging_detail(replay):
    replay.discover(payload())
    assert replay.publish(payload(shots=3))
    postponed = payload("POST", shots=0)
    with Session(replay.engine) as session:
        service = SyncService(replay.client, session)
        service._store_fixture_raw(postponed, full_detail=True)
        session.commit()
        assert session.get(Fixture, FIXTURE).status == "POST"
        values = session.query(FixturePlayerStatistic.value).filter_by(fixture_id=FIXTURE, player_id=11, type_id=42).all()
        assert values == [(3,)]
        assert session.query(FixturePlayer).filter_by(fixture_id=FIXTURE).count() == 22


def test_reobserved_accepted_revision_can_recover_new_quarantine(replay, monkeypatch):
    replay.discover(payload())
    monkeypatch.setenv("RUNTIME_RELEASE_ID", "original-release")
    assert replay.publish(payload())
    replay.quarantine()
    replay.sql("update fixture_stats_quality_exclusions set last_checked_at=now()")
    monkeypatch.setenv("RUNTIME_RELEASE_ID", "new-release")
    assert replay.publish(payload())
    assert replay.sql("select quality_status,release_id from fixture_detail_snapshots") == [("accepted", "original-release")]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]


def test_partial_starting_lineup_cannot_release_quarantine(replay):
    replay.discover(payload())
    replay.quarantine()
    data = payload()
    data["lineups"] = [data["lineups"][0], data["lineups"][-1]]
    with pytest.raises(ValueError, match="complete starting lineups"):
        replay.publish(data)
    assert replay.shots() == []
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]


def test_postponed_lineup_queue_and_publication_validators_are_consistent(replay, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    from scripts import sync_confirmed_lineups as lineups
    from scripts.validate_moneyline_coverage import HIDDEN_FIXTURE_STATUSES
    from scripts.verify_fixture_delivery_parity import is_hidden as parity_hidden

    class Clock(datetime):
        @classmethod
        def utcnow(cls):
            return datetime(2026, 10, 10, 12)

    monkeypatch.setattr(lineups, "datetime", Clock)
    monkeypatch.setattr(lineups, "get_engine", lambda: replay.engine)
    replay.discover(payload("POST"))
    assert lineups.fetch_candidate_fixture_ids(48, 48, [8], 10) == []
    assert "POST" in HIDDEN_FIXTURE_STATUSES
    assert parity_hidden({"status": "POST"})
    replay.discover(payload("NS"))
    assert lineups.fetch_candidate_fixture_ids(48, 48, [8], 10) == [FIXTURE]


def test_provider_still_postponed_restores_the_normal_discovery_gate(replay):
    replay.discover(payload())
    replay.quarantine()
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == [FIXTURE]
    with replay.engine.connect() as connection:
        conn = connection.connection.driver_connection
        conn.row_factory = sqlite3.Row
        delivery.ensure_ledger(conn)
        delivery.ledger_attempt_start(conn, FIXTURE, delivery.utc_now(), 8, 10)
        assessment = delivery.assess_provider_payload(payload("POST"))
        delivery.mark_provider_unavailable(replay.url, conn, FIXTURE, 1, "still postponed",
                                          evidence={"provider_status": "POST"}, assessment=assessment)
        assert delivery.candidate_fixture_ids(conn, [8], 72, 10) == []
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == []
    assert replay.sql("select status,home_score,away_score from fixtures") == [("POST", None, None)]


def test_recovery_rejects_invented_statistic_even_if_staged(replay):
    replay.discover(payload())
    replay.quarantine()
    data = payload()
    data["lineups"][0]["details"] = data["lineups"][0]["details"][:1]
    assessment = delivery.assess_provider_payload(data)
    snapshot_id = delivery.persist_provider_snapshot(replay.url, FIXTURE, 8, 10, data, assessment,
                  delivery.provider_payload_hash(data), delivery.normalized_provider_hash(data))
    delivery.store_provider_detail(replay.engine, replay.client, FIXTURE, data, assessment)
    with Session(replay.engine) as session:
        session.add(FixturePlayerStatistic(fixture_id=FIXTURE, player_id=11, team_id=101,
                    type_id=42, code="42", value=0))
        session.commit()
    with pytest.raises(ValueError, match="differs from the captured provider"):
        replay.export(data, snapshot_id)
    assert replay.shots() == []
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]


def test_missing_postponement_provenance_does_not_bypass_retry_gate(replay):
    replay.discover(payload())
    replay.quarantine()
    replay.sql("update fixture_stats_quality_exclusions set evidence='{}'")
    assert delivery.candidate_target_fixture_ids(replay.url, [8], 10, False) == []
    assert delivery.excluded_target_fixture_ids(replay.url, [FIXTURE]) == {FIXTURE}


def test_publication_holds_quarantine_identity_until_commit(replay, monkeypatch):
    from scripts import export_to_supabase as exporter

    replay.discover(payload())
    replay.quarantine()
    locked, finish = threading.Event(), threading.Event()
    original = exporter.lock_fixture_recovery
    errors = []

    def pause_under_actual_locks(*args, **kwargs):
        result = original(*args, **kwargs)
        locked.set()
        assert finish.wait(5)
        return result

    def worker():
        try:
            assert replay.publish(payload())
        except BaseException as error:
            errors.append(error)

    monkeypatch.setattr(exporter, "lock_fixture_recovery", pause_under_actual_locks)
    thread = threading.Thread(target=worker)
    thread.start()
    try:
        assert locked.wait(5)
        with psycopg2.connect(replay.url) as competing:
            with competing.cursor() as cur:
                cur.execute("set local lock_timeout='150ms'")
                with pytest.raises(psycopg2.errors.LockNotAvailable):
                    cur.execute("update fixture_stats_quality_exclusions set exclusion_type='duplicate' where fixture_id=%s", (FIXTURE,))
            competing.rollback()
    finally:
        finish.set()
        thread.join(10)
    assert not thread.is_alive() and not errors
    assert replay.shots() == [(2,)]
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(0,)]


def test_fixture_core_cannot_fall_back_to_unguarded_rest(monkeypatch):
    from scripts import export_to_supabase as exporter

    monkeypatch.setattr(exporter, "SUPABASE_DB_URL", None)
    monkeypatch.setattr(exporter, "filter_rows_for_remote_schema", lambda table, rows: rows)
    with pytest.raises(RuntimeError, match="requires PostgreSQL"):
        exporter.upsert_table("fixtures", [{"id": FIXTURE, "home_score": 1, "away_score": 0}], "id", False)
    assert exporter.upsert_table("fixtures", [{"id": FIXTURE}], "id", True) == (1, 0)


def test_fixture_core_skips_noop_updates_but_delivers_real_changes(replay):
    replay.discover(payload("NS"))
    replay.sql("""
      create table fixture_update_audit(fixture_id bigint not null);
      create function record_fixture_update() returns trigger language plpgsql as $$
      begin
        insert into fixture_update_audit values(new.id);
        return null;
      end $$;
      create trigger record_fixture_update
      after update on fixtures for each row execute function record_fixture_update();
    """)
    columns = (
        "id", "home_team_id", "away_team_id", "league_id", "season_id",
        "starting_at", "status", "status_code", "home_score", "away_score",
    )
    current = dict(zip(columns, replay.sql(
        f"select {','.join(columns)} from fixtures where id=%s", (FIXTURE,),
    )[0]))

    upsert_fixture_core(replay.conn, [current])
    assert replay.sql("select count(*) from fixture_update_audit") == [(0,)]

    changed = dict(current, status="FT" if current["status"] != "FT" else "NS")
    upsert_fixture_core(replay.conn, [changed])
    assert replay.sql("select fixture_id from fixture_update_audit") == [(FIXTURE,)]
    assert replay.sql("select status from fixtures where id=%s", (FIXTURE,)) == [(changed["status"],)]


def test_core_batch_preserves_normal_results_and_withholds_only_recovery(replay):
    replay.discover(payload())
    replay.quarantine()
    replacement = payload(fixture_id=FIXTURE + 1)
    replay.discover(replacement)
    rows = [{"id": fixture_id, "status": "FT", "status_code": "FT", "home_score": 2, "away_score": 1}
            for fixture_id in (FIXTURE + 1, FIXTURE)]
    upsert_fixture_core(replay.conn, rows)
    assert replay.sql("select id,home_score,away_score from fixtures order by id") == [(FIXTURE, None, None), (FIXTURE + 1, 2, 1)]
    assert rows[1]["home_score"] == 2  # No mutation of source evidence.


@pytest.mark.parametrize("invalid", ["decimal_team", "foreign_lineup", "decimal_stat_type"])
def test_recovery_requires_exact_detail_identities(replay, invalid):
    replay.discover(payload())
    replay.quarantine()
    data = payload()
    if invalid == "decimal_team":
        data["lineups"][0]["team_id"] = 101.0
    elif invalid == "foreign_lineup":
        data["lineups"][0]["fixture_id"] = FIXTURE + 1
    else:
        data["lineups"][0]["details"][1]["type_id"] = 42.0
    with pytest.raises(ValueError, match="identity"):
        replay.publish(data)
    assert replay.shots() == []
    assert replay.sql("select count(*) from fixture_stats_quality_exclusions") == [(1,)]


def test_persistent_provider_identity_gap_keeps_valid_updates_and_recovers_automatically(replay):
    from datetime import timedelta
    from scripts import fixture_source_generation as source
    from scripts.refresh_fixture_delivery import classify_schedule, pending_source_fixtures

    replay.sql("""
      create table public.leagues (id bigint primary key, name text);
      insert into public.leagues values (8,'Premier League'), (648,'Brazil');
    """)
    base = datetime(2027, 1, 1, 12, tzinfo=timezone.utc)
    unresolved = {"id": 900, "league_id": 648, "season_id": 99,
                  "starting_at": "2027-01-27T00:00:00+00:00"}
    gap = {**unresolved, "status": "NS", "status_code": "NS", "provider_placeholder": False,
           "home_team_id": None, "away_team_id": None}
    known = []

    def ordinary(day, missing=True, disappear=False):
        now = base + timedelta(days=day)
        start, end = str(now.date() - timedelta(days=2)), str(now.date() + timedelta(days=43))
        schedule = [*known]
        if not missing:
            schedule.append({**gap, "home_team_id": 51, "away_team_id": 52,
                             "league_name": "Brazil", "home_team_name": "Fluminense", "away_team_name": "Mirassol"})
        ids = sorted(row["id"] for row in schedule) + ([gap["id"]] if missing and not disappear else [])
        evidence = {
            "version": 1, "complete": True, "time_basis": "UTC", "leagues": [8, 648],
            "requested_start": start, "requested_end": end, "started_at": (now - timedelta(seconds=12)).isoformat(),
            "completed_at": (now - timedelta(seconds=2)).isoformat(), "fixture_ids": ids,
            "collections": [{"requested_start": start, "requested_end": end,
                             "complete": True, "page_count": 3, "rows": len(ids)}],
            "identity_retries": [] if disappear or not missing else [{
                "fixture_id": gap["id"], "league_id": 648, "outcome": "identity_still_unresolved",
                "confirmed_missing_participants": unresolved,
            }],
        }
        pending = source.isolate_pending_identities(evidence, [gap]) if missing and not disappear else []
        with replay.conn, replay.conn.cursor() as cur:
            source.lock_source_writes(cur)
            core_rows, _ = source.core_snapshot(schedule)
            upsert_fixture_core(replay.conn, core_rows, defer_commit=True)
            generation = source.build_generation(
                cur, evidence, schedule, "primary", now=now, pending_identities=pending,
            )
            source.record_generation(cur, generation)
        with replay.conn.cursor() as cur:
            first, last = date.fromisoformat(start), date.fromisoformat(end)
            witness = source.select_generation(cur, datetime.fromisoformat(start + "T00:00:00+00:00"),
                                               datetime.fromisoformat(end + "T00:00:00+00:00"),
                                               [8, 648], 540, now=now)
            projection_rows = [{**row, "starting_at": source.instant(row["starting_at"])} for row in schedule]
            projection_rows += pending_source_fixtures(cur, witness, first, last, [8, 648])
            accepted, quality, _ = classify_schedule(projection_rows, first, last, now=now)
        replay.conn.commit()
        return generation, accepted, quality

    for day in range(3):
        known.append({
            "id": 100 + day, "league_id": 8, "season_id": 10,
            "starting_at": "2027-01-02T12:00:00+00:00",
            "status": "NS", "status_code": "NS",
            "home_team_id": 101 + day, "away_team_id": 201 + day,
            "league_name": "Premier League", "home_team_name": "Home", "away_team_name": "Away",
        })
        generation, accepted, quality = ordinary(day)
        assert generation["provider"]["fixture_rows"] == day + 2
        assert generation["export"] == {"complete": False, "rows": day + 1, "readback_rows": day + 1}
        assert [row["id"] for row in accepted] == list(range(100, 101 + day))
        assert quality["state"] == "degraded"
        assert [row["fixture_id"] for row in quality["quarantined"]] == [gap["id"]]
        assert replay.sql("select id from fixtures where id=%s", (gap["id"],)) == []
    with pytest.raises(ValueError, match="absent from provider coverage"):
        ordinary(3, disappear=True)
    generation, accepted, quality = ordinary(3, missing=False)
    assert generation["export"] == {"complete": True, "rows": 4, "readback_rows": 4}
    assert "pending_identities" not in generation and quality["state"] == "complete"
    assert [row["id"] for row in accepted] == [100, 101, 102, gap["id"]]
    assert replay.sql("select home_team_id,away_team_id from fixtures where id=%s", (gap["id"],)) == [(51, 52)]


@pytest.mark.parametrize("worker", ["scheduled", "direct"])
@pytest.mark.parametrize("bad", [payload("LIVE"), payload(complete=False)])
def test_incomplete_recheck_preserves_acceptance(replay, monkeypatch, tmp_path, worker, bad):
    from scripts import reconcile_stats_provider_queue as queue

    replay.discover(payload())
    assert replay.publish(payload())
    snapshot = replay.sql("select id from fixture_detail_snapshots where quality_status='accepted'")[0][0]
    replay.sql("""insert into fixture_detail_delivery_status
        (fixture_id,status,provider_finished,accepted_snapshot_id,updated_at)
        values (%s,'verified',true,%s,now())""", (FIXTURE, snapshot))
    replay.sql("""insert into operations.player_history_review (fixture_id,disposition)
                  values (%s,'retained')""", (FIXTURE,))
    monkeypatch.setenv("JXD_DB_PATH", str(replay.engine.url.database))
    monkeypatch.setattr(delivery, "SOURCE_DB", str(replay.engine.url.database))
    monkeypatch.setenv("SUPABASE_DB_URL_SESSION", replay.url)
    monkeypatch.setattr(queue, "fetch_provider_fixtures", lambda *args: ({FIXTURE: bad}, {}, 1))
    replay.client.request.return_value = {"data": bad}
    cmd = queue if worker == "scheduled" else delivery
    monkeypatch.setattr(cmd, "SportMonksClient", lambda: replay.client)
    monkeypatch.setattr(cmd, "acquire_process_lock", lambda: 0)
    flags = ["--batch-size", "1", "--max-batches", "1"] if cmd is queue else ["--fixture-ids", str(FIXTURE)]
    report = tmp_path / "history.json"
    monkeypatch.setattr(sys, "argv", [worker, "--leagues", "8", "--force", *flags, "--report-json", str(report)])
    assert cmd.main() == 0
    assert json.loads(report.read_text())["history"][0]["decision"] == "incomplete"
    assert replay.sql("""select status,provider_finished,accepted_snapshot_id,next_revalidation_at>now()
                         from fixture_detail_delivery_status""") == [("verified", True, snapshot, True)]
    assert replay.shots() == [(2,)]
