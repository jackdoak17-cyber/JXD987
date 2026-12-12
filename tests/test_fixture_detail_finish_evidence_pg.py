"""Exercise the serving finish stamp in an owned, disposable PostgreSQL cluster."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import pytest


MIGRATION = Path(__file__).resolve().parents[1] / "supabase/migrations/20261212104001_fixture_detail_finish_evidence.sql"


def _unused_loopback_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


@pytest.mark.skipif(
    os.geteuid() == 0 or any(shutil.which(tool) is None for tool in ("initdb", "pg_ctl")),
    reason="requires a non-root local PostgreSQL installation",
)
def test_finish_stamp_is_one_chance_per_real_core_revision() -> None:
    with tempfile.TemporaryDirectory(prefix="fixture-finish-pg-") as temporary:
        data = Path(temporary) / "data"
        log = Path(temporary) / "server.log"
        port = _unused_loopback_port()
        subprocess.run(["initdb", "-D", str(data), "-A", "trust", "-U", "postgres"],
                       check=True, stdout=subprocess.DEVNULL)
        subprocess.run(["pg_ctl", "-D", str(data), "-o",
                        f"-c listen_addresses=127.0.0.1 -p {port}",
                        "-l", str(log), "start"], check=True, stdout=subprocess.DEVNULL)
        try:
            with psycopg2.connect(host="127.0.0.1", port=port, user="postgres") as conn:
                with conn.cursor() as cur:
                    cur.execute("select current_setting('data_directory')")
                    assert Path(cur.fetchone()[0]).resolve() == data.resolve()
                    cur.execute("""create table public.fixtures (
                        id bigint primary key, status text, status_code text,
                        home_score integer, away_score integer,
                        starting_at timestamptz, other_field text)""")
                    cur.execute("""insert into public.fixtures values
                        (1, 'FT', 'FT', 1, 0, now() - interval '2 hours', null),
                        (2, 'INPLAY', 'INPLAY', 1, 0, now() - interval '2 hours', null),
                        (3, 'INPLAY', 'INPLAY', 1, 0, now() - interval '5 hours', null)""")
                    cur.execute(MIGRATION.read_text(encoding="utf-8"))

                    # An old FT row cannot acquire a fresh stamp from an
                    # otherwise unchanged core export after migration.
                    cur.execute("""update public.fixtures set status='FT',
                        status_code='FT', home_score=1, away_score=0,
                        other_field='repeat export' where id=1""")
                    cur.execute("select detail_finish_evidence_at from public.fixtures where id=1")
                    assert cur.fetchone()[0] is None

                    cur.execute("update public.fixtures set status='FT', status_code='FT' where id in (2,3)")
                    cur.execute("select detail_finish_evidence_at from public.fixtures where id=2")
                    finish_observed = cur.fetchone()[0]
                    assert finish_observed is not None
                    cur.execute("""update public.fixtures set status='FT',
                        status_code='FT', home_score=1, away_score=0 where id=2""")
                    cur.execute("select detail_finish_evidence_at from public.fixtures where id=2")
                    assert cur.fetchone()[0] == finish_observed

                    # Original 180-minute pending backoff: the transition
                    # gives a single earlier opportunity, within four hours
                    # of kickoff. A still-unfinished reply consumes it.
                    old_attempt = finish_observed - timedelta(minutes=35)
                    later_attempt = datetime.now(timezone.utc)
                    gate = """select detail_finish_evidence_at > %s
                        and starting_at >= %s - interval '4 hours'
                        from public.fixtures where id=%s"""
                    cur.execute(gate, (old_attempt, later_attempt, 2))
                    assert cur.fetchone()[0] is True
                    cur.execute(gate, (later_attempt, later_attempt + timedelta(minutes=40), 2))
                    assert cur.fetchone()[0] is False
                    cur.execute(gate, (old_attempt, later_attempt, 3))
                    assert cur.fetchone()[0] is False

                    cur.execute("update public.fixtures set home_score=2 where id=2")
                    cur.execute(gate, (later_attempt, later_attempt, 2))
                    assert cur.fetchone()[0] is True
                    cur.execute("update public.fixtures set status='INPLAY' where id=2")
                    cur.execute("select detail_finish_evidence_at from public.fixtures where id=2")
                    assert cur.fetchone()[0] is None
        finally:
            subprocess.run(["pg_ctl", "-D", str(data), "-m", "immediate", "stop"],
                           check=True, stdout=subprocess.DEVNULL)
