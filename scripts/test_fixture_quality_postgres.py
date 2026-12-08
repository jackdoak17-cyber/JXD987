#!/usr/bin/env python3
"""Run the real-constraint fixture replay in a disposable local PostgreSQL.

Set FIXTURE_TEST_POSTGRES_BIN to a directory containing initdb and postgres.
The server and pytest run in this process tree so isolated executor network
namespaces are supported. No remote/database credentials are accepted.
"""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time

import psycopg2


def main() -> int:
    configured = os.environ.get("FIXTURE_TEST_POSTGRES_BIN")
    postgres = Path(configured) / "postgres" if configured else Path(shutil.which("postgres") or "postgres")
    initdb = postgres.with_name("initdb")
    if not postgres.is_file() or not initdb.is_file():
        raise SystemExit("Set FIXTURE_TEST_POSTGRES_BIN to installed PostgreSQL server binaries")
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="fixture-quality-postgres-") as temp:
        subprocess.run([str(initdb), "-D", temp, "-A", "trust", "--no-locale", "-E", "UTF8", "--no-sync"], check=True, stdout=subprocess.DEVNULL)
        with open(Path(temp) / "server.log", "w") as log:
            server = subprocess.Popen([
                str(postgres), "-D", temp, "-p", str(port), "-c", "unix_socket_directories=",
                "-c", "listen_addresses=127.0.0.1", "-c", "shared_buffers=32MB",
            ], stdout=log, stderr=log)
            try:
                for _ in range(100):
                    try:
                        conn = psycopg2.connect(host="127.0.0.1", port=port, dbname="postgres")
                        break
                    except psycopg2.OperationalError:
                        if server.poll() is not None:
                            raise RuntimeError((Path(temp) / "server.log").read_text())
                        time.sleep(0.1)
                else:
                    raise RuntimeError("local test PostgreSQL did not become ready")
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute("create database audit04_fixture_quality_identity")
                conn.close()
                env = os.environ.copy()
                env["FIXTURE_QUALITY_POSTGRES_URL"] = f"host=127.0.0.1 port={port} dbname=audit04_fixture_quality_identity"
                return subprocess.run([
                    sys.executable, "-m", "pytest", "-q", "tests/test_fixture_schedule_quality_postgres.py", *sys.argv[1:],
                ], cwd=Path(__file__).resolve().parents[1], env=env).returncode
            finally:
                server.terminate()
                server.wait(timeout=20)


if __name__ == "__main__":
    raise SystemExit(main())
