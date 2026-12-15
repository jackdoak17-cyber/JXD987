#!/usr/bin/env python3
"""Reconcile one wider leaderboard cohort using the installed dedicated lane."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import tempfile

import psycopg2

LAUNCH_LEAGUES = (8, 9, 82, 301, 384, 564)
P3_HOURS = (1, 5, 9, 13, 17, 21)
MAX_RUNTIME = 205
VPS_RESERVE = 2_500_000_000
STATE = Path("/var/lib/oddssearch-leaderboard-background/attempts.json")
DATABASE_URL_FILE = Path("/etc/oddssearch/stats-export-transaction.url")
ENV_FILE = "/etc/oddssearch/leaderboard-dedicated-lane.env"

WORK = """
with scope as materialized (
  select league_id, coalesce(season_mode_season_id,rolling_season_id) as season_id
  from public.leaderboard_league_season_availability_v1
), candidate as materialized (
  select scope.league_id,scope.season_id,publication.published_at,
    (generation.generation_id is not null) as active_generation,
    coalesce(cursor.committed_version,0)>coalesce(publication.published_cursor,0)
       as committed_work,
    exists (
      select 1
      from leaderboard_shadow_v1.fixture_capture_queue queue
      join public.fixtures fixture on fixture.id=queue.fixture_id
      where (fixture.league_id,fixture.season_id)=(scope.league_id,scope.season_id)
    ) as capture_work
  from scope
  left join leaderboard_shadow_v1.cohort_publications publication using (league_id,season_id)
  left join leaderboard_shadow_v1.cohort_change_cursors cursor using (league_id,season_id)
  left join lateral (
    select g.generation_id from leaderboard_shadow_v1.cohort_pending_publications g
    where (g.league_id,g.season_id)=(scope.league_id,scope.season_id)
      and g.status in ('materializing','ready','processing')
    limit 1
  ) generation on true
  where scope.season_id is not null
)
select league_id,season_id,published_at,active_generation,
       committed_work or capture_work or active_generation as pending
from candidate
order by league_id
"""


def protected_window(now):
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return any(tick - timedelta(minutes=10) <= now < tick + timedelta(minutes=40)
               for tick in (midnight.replace(hour=hour, minute=24) for hour in P3_HOURS))


def select_cohort(records, attempts):
    launch = [row for row in records if row[0] in LAUNCH_LEAGUES]
    if {row[0] for row in launch if row[2] is not None and not row[4]} != set(LAUNCH_LEAGUES):
        return None, "launch_priority"
    waiting = [row for row in records if row[0] not in LAUNCH_LEAGUES and row[4]]
    if not waiting:
        return None, "caught_up"
    eligible = min(waiting, key=lambda row: (
        attempts.get(f"{row[0]}/{row[1]}", ""),
        not row[3], row[2] is not None, row[2] or datetime.min.replace(tzinfo=timezone.utc),
        row[0], row[1],
    ))
    return eligible[:2], f"{len(waiting)} wider cohorts pending"


def read_work():
    url = DATABASE_URL_FILE.read_text().strip()
    if "cxgnnelmgoagopngjosv" not in url:
        raise RuntimeError("production database pin changed")
    with psycopg2.connect(url, connect_timeout=5,
                          options="-c default_transaction_read_only=on -c statement_timeout=4000") as con, con.cursor() as cur:
        cur.execute("""
          select worker_enabled and capture_enabled and not backfill_enabled
             and not resource_paused and resource_pause_reason is null,
             not exists(select 1 from operations.certification_dashboard where active_job_id is not null)
          from leaderboard_shadow_v1.pipeline_state where singleton
        """)
        worker, certification_idle = cur.fetchone()
        if not worker:
            return [], "worker_resource_guard"
        if not certification_idle:
            return [], "certification_priority"
        cur.execute(WORK)
        return cur.fetchall(), None


def save_attempts(attempts):
    with tempfile.NamedTemporaryFile(dir=STATE.parent, mode="w", encoding="utf-8", delete=False) as staged:
        try:
            json.dump(attempts, staged, sort_keys=True)
            staged.write("\n")
            staged.flush()
            os.fsync(staged.fileno())
            os.replace(staged.name, STATE)
        finally:
            Path(staged.name).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    if not args.dry_run and protected_window(now):
        print("Background leaderboard held: P3 reserve", flush=True)
        return
    if not args.dry_run and 5 <= now.minute < 10:
        print("Background leaderboard held: hourly certification scheduler", flush=True)
        return
    disk = os.statvfs("/opt/odds-sync")
    if disk.f_bavail * disk.f_frsize < VPS_RESERVE:
        print("Background leaderboard held: disk reserve", flush=True)
        return
    records, hold = read_work()
    if hold:
        print(f"Background leaderboard held: {hold}", flush=True)
        return
    attempts = json.loads(STATE.read_text()) if STATE.exists() else {}
    chosen, reason = select_cohort(records, attempts)
    if chosen is None:
        print(f"Background leaderboard: {reason}", flush=True)
        return
    cohort = f"{chosen[0]}/{chosen[1]}"
    print(f"Background leaderboard {cohort}: {reason}; dry_run={args.dry_run}", flush=True)
    if args.dry_run:
        return
    worker = Path(os.environ["LEADERBOARD_BACKGROUND_WORKER"]).resolve(strict=True)
    if worker.name != "run_leaderboard_dedicated_lane.sh" or not worker.is_relative_to("/opt/odds-sync"):
        raise RuntimeError("background worker pin is invalid")
    attempts = {f"{row[0]}/{row[1]}": attempts[f"{row[0]}/{row[1]}"] for row in records
                if f"{row[0]}/{row[1]}" in attempts}
    attempts[cohort] = now.isoformat()
    save_attempts(attempts)
    result = subprocess.run([str(worker)], cwd=worker.parents[2], timeout=MAX_RUNTIME,
        env={**os.environ, "LEADERBOARD_DEDICATED_LANE_COHORT": cohort,
             "LEADERBOARD_SHADOW_ENV_FILE": ENV_FILE}, check=False)
    if result.returncode == 75:
        print("Background leaderboard deferred by the installed dedicated-lane guard", flush=True)
        return
    result.check_returncode()


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main()
    except psycopg2.Error as error:
        raise SystemExit(f"Background leaderboard read failed ({error.pgcode})")
